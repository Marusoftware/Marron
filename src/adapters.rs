//! Device adapter contract and built-in execution backends.
//!
//! Adapters report their own capabilities. Callers must check the requested
//! capability before invoking an operation and must provide an explicit
//! authorization for every configuration change.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::OpenOptions,
    io::Write,
    net::IpAddr,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Digest;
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

#[cfg(test)]
mod bridge_port_restore_tests {
    use super::{
        bridge_port_addresses_are_link_local, bridge_port_routes_are_link_local,
        bridge_port_vlan_restore_state, required_bridge_port_vlan_snapshot,
    };
    use serde_json::json;

    #[test]
    fn captures_all_port_vlan_flags_for_rollback() {
        let state = bridge_port_vlan_restore_state(
            &json!([{"ifname":"eth0","vlans":[
                {"vlan":10,"flags":["PVID","Egress Untagged"]},
                {"vlan":20,"flags":[]},
                {"vlan":30,"flags":["Egress Untagged"]}
            ]}]),
            "eth0",
        )
        .unwrap();
        assert_eq!(
            state,
            json!([
                {"vlan_id":10,"tagged":false,"pvid":true},
                {"vlan_id":20,"tagged":true,"pvid":false},
                {"vlan_id":30,"tagged":false,"pvid":false}
            ])
        );
    }

    #[test]
    fn refuses_ambiguous_or_unrestorable_vlan_backup() {
        assert!(
            bridge_port_vlan_restore_state(
                &json!([{"ifname":"eth0","vlans":[
                    {"vlan":10,"flags":["PVID","Egress Untagged"]},
                    {"vlan":20,"flags":["PVID","Egress Untagged"]}
                ]}]),
                "eth0",
            )
            .is_err()
        );
        assert!(
            bridge_port_vlan_restore_state(
                &json!([{"ifname":"eth0","vlans":[{"vlan":10,"flags":["MASTER"]}]}]),
                "eth0",
            )
            .is_err()
        );
        assert!(
            bridge_port_vlan_restore_state(
                &json!([
                    {"ifname":"eth0","vlans":[]},
                    {"ifname":"eth0","vlans":[]}
                ]),
                "eth0",
            )
            .is_err()
        );
    }

    #[test]
    fn rollback_requires_a_confirmed_bridge_vlan_snapshot() {
        assert!(
            required_bridge_port_vlan_snapshot(&json!({
                "state": {"bridge_vlans": []}
            }))
            .is_err()
        );
        assert!(
            required_bridge_port_vlan_snapshot(&json!({
                "state": {"bridge_vlans_available": false, "bridge_vlans": []}
            }))
            .is_err()
        );
        assert_eq!(
            required_bridge_port_vlan_snapshot(&json!({
                "state": {"bridge_vlans_available": true, "bridge_vlans": []}
            }))
            .unwrap(),
            &json!([])
        );
    }

    #[test]
    fn bridge_port_preconditions_reject_layer3_addresses_and_routes() {
        assert!(bridge_port_addresses_are_link_local(&json!([
            {"ifname":"eth0","addr_info":[{"local":"169.254.1.2","scope":"link"}]},
            {"ifname":"eth0","addr_info":[{"local":"fe80::1","scope":"link"}]}
        ])));
        assert!(!bridge_port_addresses_are_link_local(&json!([
            {"ifname":"eth0","addr_info":[{"local":"192.0.2.10","scope":"global"}]}
        ])));
        assert!(bridge_port_routes_are_link_local(&json!([
            {"dst":"169.254.0.0/16","scope":"link"},
            {"dst":"fe80::/64","scope":"link"},
            {"dst":"fe80::/64"},
            {"type":"local","dst":"fe80::1","table":"local"},
            {"type":"multicast","dst":"ff00::/8","table":"local"}
        ])));
        assert!(!bridge_port_routes_are_link_local(&json!([
            {"dst":"default","gateway":"192.0.2.1"}
        ])));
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

/// Core-persisted identity and Resource ownership fence for one mutation.
/// Device adapters receive this separately from the user-controlled target.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DeviceCommandFence {
    pub operation_run_id: Uuid,
    pub operation_id: Uuid,
    pub step_id: Uuid,
    pub device_identity: Uuid,
    pub device_epoch: Uuid,
    pub ownership_generation: i64,
    pub plan_digest: String,
    pub intent_digest: String,
    pub phase: String,
    pub actor_principal_id: Uuid,
    pub compensates_operation_id: Option<Uuid>,
    pub retries_operation_id: Option<Uuid>,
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

    /// Resolve capabilities for one explicit target. Adapters with device or
    /// namespace bindings must fail closed when the target cannot be proven.
    async fn get_capabilities_for(&self, _request: &AdapterRequest) -> CapabilitySet {
        // A process-wide capability declaration cannot prove compatibility
        // with a particular device. Adapters must opt in with target checks.
        CapabilitySet::default()
    }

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

    /// Mutating Operations entry point. Implementations must explicitly
    /// support the persisted Resource fence; the default fails closed.
    async fn apply_with_fencing(
        &self,
        _request: &AdapterRequest,
        _fencing: &DeviceCommandFence,
        _authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        Err(AdapterError::new(
            "fencing_unsupported",
            "Adapter does not implement endpoint-side Resource fencing",
            false,
        ))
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

    async fn rollback_with_fencing(
        &self,
        _request: &AdapterRequest,
        _backup: &Value,
        _fencing: &DeviceCommandFence,
        _authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        Err(AdapterError::new(
            "fencing_unsupported",
            "Adapter does not implement endpoint-side Resource fencing for Rollback",
            false,
        ))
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
    registry.register(Arc::new(LinuxNativeAdapter::from_env()));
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
    bindings: Vec<LinuxNativeBinding>,
    namespace_path: PathBuf,
    #[cfg(test)]
    test_network_admin: bool,
    #[cfg(test)]
    test_unmanaged: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct NetworkNamespaceIdentity {
    device: u64,
    inode: u64,
    link: String,
}

impl NetworkNamespaceIdentity {
    fn read(path: &Path) -> Result<Self, AdapterError> {
        let metadata = std::fs::metadata(path).map_err(|_| {
            AdapterError::new(
                "network_namespace_unavailable",
                "the bound network namespace is no longer available",
                true,
            )
        })?;
        let link = std::fs::read_link(path).map_err(|_| {
            AdapterError::new(
                "network_namespace_unavailable",
                "the bound network namespace identity cannot be read",
                true,
            )
        })?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            link: link.to_string_lossy().into_owned(),
        })
    }
}

#[derive(Clone, Debug)]
struct LinuxNativeBinding {
    tenant_id: Uuid,
    resource_id: Uuid,
    namespace: NetworkNamespaceIdentity,
}

impl Default for LinuxNativeAdapter {
    fn default() -> Self {
        Self {
            ip_binary: PathBuf::from("ip"),
            bridge_binary: PathBuf::from("bridge"),
            bindings: Vec::new(),
            namespace_path: PathBuf::from("/proc/self/ns/net"),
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
            bindings: Vec::new(),
            namespace_path: PathBuf::from("/proc/self/ns/net"),
            #[cfg(test)]
            test_network_admin: false,
            #[cfg(test)]
            test_unmanaged: false,
        }
    }

    /// Bind this adapter to one Resource in the network namespace occupied by
    /// the Adapter process at configuration time.
    pub fn bind_to_current_namespace(
        mut self,
        tenant_id: Uuid,
        resource_id: Uuid,
    ) -> Result<Self, AdapterError> {
        let namespace = NetworkNamespaceIdentity::read(&self.namespace_path)?;
        self.bindings = vec![LinuxNativeBinding {
            tenant_id,
            resource_id,
            namespace,
        }];
        Ok(self)
    }

    /// Bind an explicit set of Resources in the current namespace. Every
    /// Resource remains independently checked against its tenant and ID.
    pub fn bind_resources_to_current_namespace(
        mut self,
        tenant_id: Uuid,
        resource_ids: &[Uuid],
    ) -> Result<Self, AdapterError> {
        let mut unique = BTreeSet::new();
        if resource_ids.is_empty()
            || resource_ids
                .iter()
                .any(|resource_id| resource_id.is_nil() || !unique.insert(*resource_id))
        {
            return Err(AdapterError::new(
                "invalid_resource_binding",
                "Linux Native requires a non-empty set of unique Resource IDs",
                false,
            ));
        }
        let namespace = NetworkNamespaceIdentity::read(&self.namespace_path)?;
        self.bindings = resource_ids
            .iter()
            .map(|resource_id| LinuxNativeBinding {
                tenant_id,
                resource_id: *resource_id,
                namespace: namespace.clone(),
            })
            .collect();
        Ok(self)
    }

    pub fn from_env() -> Self {
        let adapter = Self::default();
        let tenant_id = std::env::var("MARRON_LINUX_NATIVE_TENANT_ID")
            .ok()
            .and_then(|value| Uuid::parse_str(&value).ok());
        let resource_ids = std::env::var("MARRON_LINUX_NATIVE_RESOURCE_IDS")
            .ok()
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(Uuid::parse_str)
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose();
        let resource_ids = match resource_ids {
            Ok(Some(resource_ids)) => Some(resource_ids),
            Ok(None) => std::env::var("MARRON_LINUX_NATIVE_RESOURCE_ID")
                .ok()
                .and_then(|value| Uuid::parse_str(&value).ok())
                .map(|resource_id| vec![resource_id]),
            Err(error) => {
                tracing::warn!(%error, "Linux Native Adapter remains unbound: invalid Resource ID list");
                None
            }
        };
        match (tenant_id, resource_ids) {
            (Some(tenant_id), Some(resource_ids)) => {
                match adapter
                    .clone()
                    .bind_resources_to_current_namespace(tenant_id, &resource_ids)
                {
                    Ok(adapter) => adapter,
                    Err(error) => {
                        tracing::warn!(code = %error.code, "Linux Native Adapter remains unbound: {}", error.message);
                        adapter
                    }
                }
            }
            _ => {
                tracing::info!(
                    "Linux Native Adapter is unbound; configure MARRON_LINUX_NATIVE_TENANT_ID and MARRON_LINUX_NATIVE_RESOURCE_IDS to enable Resource bindings"
                );
                adapter
            }
        }
    }

    fn validate_target(&self, request: &AdapterRequest) -> Result<(), AdapterError> {
        if self.bindings.is_empty() {
            return Err(AdapterError::new(
                "resource_not_bound",
                "Linux Native is not bound to a specific tenant, Resource, and network namespace",
                false,
            ));
        }
        let binding = self
            .bindings
            .iter()
            .find(|binding| {
                binding.tenant_id == request.tenant_id && binding.resource_id == request.resource_id
            })
            .ok_or_else(|| {
                AdapterError::new(
                    "resource_binding_mismatch",
                    "request tenant or Resource is not in the Linux Native binding allowlist",
                    false,
                )
            })?;
        for (field, expected) in [
            ("tenant_id", binding.tenant_id),
            ("resource_id", binding.resource_id),
        ] {
            if let Some(value) = request.target.get(field) {
                let actual = value.as_str().and_then(|value| Uuid::parse_str(value).ok());
                if actual != Some(expected) {
                    return Err(AdapterError::new(
                        "resource_binding_mismatch",
                        format!("Adapter target {field} does not match the Linux Native binding"),
                        false,
                    ));
                }
            }
        }
        let current = NetworkNamespaceIdentity::read(&self.namespace_path)?;
        if current != binding.namespace {
            return Err(AdapterError::new(
                "network_namespace_mismatch",
                "the Adapter process is no longer in its bound network namespace",
                false,
            ));
        }
        Ok(())
    }

    async fn runtime_capabilities(&self) -> CapabilitySet {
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
        // Direct runtime capability inspection never exposes mutation. The
        // Resource-scoped method adds fenced Agent capabilities after explicit
        // opt-in, enrollment, key, and socket checks.
        #[cfg(test)]
        if self.has_network_admin() && self.manager_state().await == NetworkManagerState::Unmanaged
        {
            capabilities.insert("config.apply".into());
            capabilities.insert("config.rollback".into());
        }
        CapabilitySet(capabilities)
    }

    #[cfg(test)]
    fn enable_isolated_test_changes(&mut self) {
        self.test_network_admin = true;
        self.test_unmanaged = true;
    }

    #[cfg(test)]
    fn has_network_admin(&self) -> bool {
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
            let mut routes = self
                .ip_json(&["-j", "route", "show", "table", "all"])
                .await?
                .as_array()
                .cloned()
                .ok_or_else(|| {
                    AdapterError::new(
                        "invalid_adapter_output",
                        "IPv4 route state must be an array",
                        false,
                    )
                })?;
            let ipv6_routes = self
                .ip_json(&["-6", "-j", "route", "show", "table", "all"])
                .await?;
            routes.extend(ipv6_routes.as_array().cloned().ok_or_else(|| {
                AdapterError::new(
                    "invalid_adapter_output",
                    "IPv6 route state must be an array",
                    false,
                )
            })?);
            state.insert("routes".into(), Value::Array(routes));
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
                    state.insert("bridge_vlans_available".into(), Value::Bool(true));
                }
                Err(error) if error.code == "command_not_found" => {
                    state.insert("bridge_vlans".into(), json!([]));
                    state.insert("bridge_vlans_available".into(), Value::Bool(false));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(Value::Object(state))
    }

    #[cfg(test)]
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
                    "ip".into(),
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
                    "ip".into(),
                    "link".into(),
                    "set".into(),
                    "dev".into(),
                    interface.into(),
                    state.into(),
                ])
            }
            "set_bridge_port_membership" => {
                let bridge_interface = request
                    .target
                    .get("bridge_interface")
                    .and_then(Value::as_str)
                    .filter(|value| valid_interface_name(value) && *value != interface)
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_input",
                            "bridge_interface must identify a different valid Bridge interface",
                            false,
                        )
                    })?;
                let present = request
                    .target
                    .get("present")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        AdapterError::new("invalid_input", "present must be a boolean", false)
                    })?;
                self.validate_bridge_port_membership(bridge_interface, interface, present)
                    .await?;
                Ok(vec![
                    "ip".into(),
                    "link".into(),
                    "set".into(),
                    "dev".into(),
                    interface.into(),
                    if present {
                        "master".into()
                    } else {
                        "nomaster".into()
                    },
                    if present {
                        bridge_interface.into()
                    } else {
                        String::new()
                    },
                ]
                .into_iter()
                .filter(|value| !value.is_empty())
                .collect())
            }
            "add_address" | "remove_address" => {
                let address = validated_mutable_ip_cidr(request.target.get("address"))?;
                let verb = if action == "add_address" {
                    "add"
                } else {
                    "del"
                };
                let mut command = vec![
                    "ip".into(),
                    "address".into(),
                    verb.into(),
                    address,
                    "dev".into(),
                    interface.into(),
                ];
                if action == "add_address" {
                    if let Some(scope) = request.target.get("scope").and_then(Value::as_str) {
                        if !matches!(scope, "global" | "link" | "host" | "site" | "nowhere") {
                            return Err(AdapterError::new(
                                "invalid_input",
                                "address scope is invalid",
                                false,
                            ));
                        }
                        command.extend(["scope".into(), scope.into()]);
                    }
                    if let Some(label) = request.target.get("label").and_then(Value::as_str) {
                        if label.is_empty()
                            || label.len() > 15
                            || !label
                                .bytes()
                                .all(|byte| byte.is_ascii_alphanumeric() || b"_.:-".contains(&byte))
                        {
                            return Err(AdapterError::new(
                                "invalid_input",
                                "address label is invalid",
                                false,
                            ));
                        }
                        command.extend(["label".into(), label.into()]);
                    }
                }
                Ok(command)
            }
            "add_bridge_vlan" | "remove_bridge_vlan" => {
                let vlan_id = request
                    .target
                    .get("vlan_id")
                    .and_then(Value::as_u64)
                    .filter(|vlan| (1..=4094).contains(vlan))
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_input",
                            "vlan_id must be between 1 and 4094",
                            false,
                        )
                    })?;
                // Preview checks command availability before the plan can be approved.
                run_command(
                    &self.bridge_binary,
                    &["-j", "vlan", "show"],
                    COMMAND_TIMEOUT,
                )
                .await?;
                let verb = if action == "add_bridge_vlan" {
                    "add"
                } else {
                    "del"
                };
                Ok(vec![
                    "bridge".into(),
                    "vlan".into(),
                    verb.into(),
                    "dev".into(),
                    interface.into(),
                    "vid".into(),
                    vlan_id.to_string(),
                ])
            }
            "set_bridge_vlan_membership" => {
                let bridge_interface = request
                    .target
                    .get("bridge_interface")
                    .and_then(Value::as_str)
                    .filter(|value| valid_interface_name(value) && *value != interface)
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_input",
                            "bridge_interface must identify a different valid Bridge interface",
                            false,
                        )
                    })?;
                let vlan_id = request
                    .target
                    .get("vlan_id")
                    .and_then(Value::as_u64)
                    .filter(|vlan| (1..=4094).contains(vlan))
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_input",
                            "vlan_id must be between 1 and 4094",
                            false,
                        )
                    })?;
                let present = request
                    .target
                    .get("present")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        AdapterError::new("invalid_input", "present must be a boolean", false)
                    })?;
                let tagged = request
                    .target
                    .get("tagged")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        AdapterError::new("invalid_input", "tagged must be a boolean", false)
                    })?;
                let pvid = request
                    .target
                    .get("pvid")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        AdapterError::new("invalid_input", "pvid must be a boolean", false)
                    })?;
                if (pvid && tagged) || (!tagged && !present) {
                    return Err(AdapterError::new(
                        "invalid_input",
                        "PVID must be untagged, and an absent membership cannot carry VLAN flags",
                        false,
                    ));
                }
                self.validate_bridge_vlan_port(bridge_interface, interface)
                    .await?;
                let mut arguments = vec![
                    "vlan".into(),
                    if present { "add".into() } else { "del".into() },
                    "dev".into(),
                    interface.into(),
                    "vid".into(),
                    vlan_id.to_string(),
                ];
                if present && !tagged {
                    arguments.push("untagged".into());
                }
                if present && pvid {
                    arguments.push("pvid".into());
                }
                // Validate bridge command availability without performing a write.
                run_command(
                    &self.bridge_binary,
                    &["-j", "vlan", "show", "dev", interface],
                    COMMAND_TIMEOUT,
                )
                .await?;
                let mut command = vec!["bridge".into()];
                command.extend(arguments);
                Ok(command)
            }
            "set_bridge_vlan_filtering" => {
                let enabled = request
                    .target
                    .get("enabled")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        AdapterError::new("invalid_input", "enabled must be a boolean", false)
                    })?;
                let links = self
                    .ip_json(&["-j", "-d", "link", "show", "dev", interface])
                    .await?;
                let is_bridge = links.as_array().is_some_and(|items| {
                    items.iter().any(|item| {
                        item.pointer("/linkinfo/info_kind").and_then(Value::as_str)
                            == Some("bridge")
                    })
                });
                if !is_bridge {
                    return Err(AdapterError::new(
                        "invalid_input",
                        "set_bridge_vlan_filtering requires an existing Bridge interface",
                        false,
                    ));
                }
                Ok(vec![
                    "ip".into(),
                    "link".into(),
                    "set".into(),
                    "dev".into(),
                    interface.into(),
                    "type".into(),
                    "bridge".into(),
                    "vlan_filtering".into(),
                    if enabled { "1".into() } else { "0".into() },
                ])
            }
            _ => Err(AdapterError::new(
                "unsupported_configuration",
                "Linux Native does not support the requested configuration action",
                false,
            )),
        }
    }

    async fn validate_bridge_vlan_port(
        &self,
        bridge_interface: &str,
        port_interface: &str,
    ) -> Result<(), AdapterError> {
        let bridge = self
            .ip_json(&["-j", "-d", "link", "show", "dev", bridge_interface])
            .await?;
        let bridge_is_vlan_filtering = bridge.as_array().is_some_and(|items| {
            items.iter().any(|item| {
                item.pointer("/linkinfo/info_kind").and_then(Value::as_str) == Some("bridge")
                    && item
                        .pointer("/linkinfo/info_data/vlan_filtering")
                        .and_then(|value| {
                            value
                                .as_bool()
                                .or_else(|| value.as_u64().map(|enabled| enabled != 0))
                        })
                        == Some(true)
            })
        });
        if !bridge_is_vlan_filtering {
            return Err(AdapterError::new(
                "invalid_input",
                "bridge_interface must be an existing VLAN-filtering Bridge",
                false,
            ));
        }
        let port = self
            .ip_json(&["-j", "-d", "link", "show", "dev", port_interface])
            .await?;
        let port_is_member = port.as_array().is_some_and(|items| {
            items
                .iter()
                .any(|item| item.get("master").and_then(Value::as_str) == Some(bridge_interface))
        });
        if !port_is_member {
            return Err(AdapterError::new(
                "invalid_input",
                "interface must be a member of bridge_interface",
                false,
            ));
        }
        Ok(())
    }

    async fn validate_bridge_port_membership(
        &self,
        bridge_interface: &str,
        port_interface: &str,
        present: bool,
    ) -> Result<(), AdapterError> {
        let bridge = self
            .ip_json(&["-j", "-d", "link", "show", "dev", bridge_interface])
            .await?;
        if !bridge.as_array().is_some_and(|items| {
            items.len() == 1
                && items[0]
                    .pointer("/linkinfo/info_kind")
                    .and_then(Value::as_str)
                    == Some("bridge")
        }) {
            return Err(AdapterError::new(
                "invalid_bridge",
                "bridge_interface must identify exactly one existing Linux Bridge",
                false,
            ));
        }
        let port = self
            .ip_json(&["-j", "-d", "link", "show", "dev", port_interface])
            .await?;
        let port_record = port
            .as_array()
            .filter(|items| items.len() == 1)
            .and_then(|items| items.first())
            .ok_or_else(|| {
                AdapterError::new(
                    "invalid_port",
                    "interface must identify exactly one existing Linux Port",
                    false,
                )
            })?;
        if matches!(
            port_record
                .pointer("/linkinfo/info_kind")
                .and_then(Value::as_str),
            Some("bridge" | "tunnel" | "bond")
        ) {
            return Err(AdapterError::new(
                "invalid_port_type",
                "Bridge Port mutation supports physical and VLAN-compatible non-Bridge, non-tunnel Interfaces only",
                false,
            ));
        }
        let current_master = port_record.get("master").and_then(Value::as_str);
        if present && current_master.is_some() {
            return Err(AdapterError::new(
                "port_already_mastered",
                "interface already belongs to a Bridge or Bond and must leave that master first",
                false,
            ));
        }
        if !present && current_master != Some(bridge_interface) {
            return Err(AdapterError::new(
                "port_master_mismatch",
                "interface must currently belong to the selected Bridge before leaving it",
                false,
            ));
        }

        let addresses = self
            .ip_json(&["-j", "address", "show", "dev", port_interface])
            .await?;
        if !bridge_port_addresses_are_link_local(&addresses) {
            return Err(AdapterError::new(
                "port_has_layer3_addresses",
                "Port has a non-link-local IP address. Move or remove Layer 3 addresses before changing Bridge membership",
                false,
            ));
        }
        let ipv4_routes = self
            .ip_json(&[
                "-4",
                "-j",
                "route",
                "show",
                "table",
                "all",
                "dev",
                port_interface,
            ])
            .await?;
        let ipv6_routes = self
            .ip_json(&[
                "-6",
                "-j",
                "route",
                "show",
                "table",
                "all",
                "dev",
                port_interface,
            ])
            .await?;
        if !bridge_port_routes_are_link_local(&ipv4_routes)
            || !bridge_port_routes_are_link_local(&ipv6_routes)
        {
            return Err(AdapterError::new(
                "port_has_layer3_routes",
                "Port has a non-link-local route. Move the route before changing Bridge membership",
                false,
            ));
        }
        // Bridge Port Rollback must be able to preserve the complete VLAN
        // state of a previously attached Port. Confirm that the read-only
        // bridge utility is available during Preview, before the Plan can be
        // approved.
        let vlan_state = run_command(
            &self.bridge_binary,
            &["-j", "vlan", "show", "dev", port_interface],
            COMMAND_TIMEOUT,
        )
        .await?;
        let vlan_state: Value = serde_json::from_slice(&vlan_state.stdout).map_err(|_| {
            AdapterError::new(
                "invalid_adapter_output",
                "bridge returned invalid Port VLAN JSON",
                false,
            )
        })?;
        bridge_port_vlan_restore_state(&vlan_state, port_interface)?;
        Ok(())
    }

    #[cfg(test)]
    async fn execute_ip(&self, arguments: &[String]) -> Result<AdapterResult, AdapterError> {
        let args = arguments.iter().map(String::as_str).collect::<Vec<_>>();
        let (binary, args) = match args.split_first() {
            Some((&"ip", args)) => (&self.ip_binary, args),
            Some((&"bridge", args)) => (&self.bridge_binary, args),
            _ => {
                return Err(AdapterError::new(
                    "invalid_operation",
                    "configuration command must start with ip or bridge",
                    false,
                ));
            }
        };
        let output = run_command(binary, args, COMMAND_TIMEOUT).await?;
        Ok(AdapterResult {
            data: json!({"exit_code": output.status_code, "success": output.status_code == 0, "stdout": String::from_utf8_lossy(&output.stdout)}),
            metadata: json!({"adapter": self.id()}),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg(test)]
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
        // A process capability is not evidence that this Adapter is assigned
        // to a particular device. Resource-scoped queries use the method below.
        CapabilitySet::default()
    }

    async fn get_capabilities_for(&self, request: &AdapterRequest) -> CapabilitySet {
        if self.validate_target(request).is_err() {
            return CapabilitySet::default();
        }
        let mut capabilities = self.runtime_capabilities().await;
        if let Ok(config) = crate::device_agent::DeviceAgentClientConfig::load(
            request.tenant_id,
            request.resource_id,
        ) && crate::device_agent::device_agent_available(&config).await
        {
            capabilities.0.insert("config.apply".into());
            if supports_device_agent_rollback_action(
                request.target.get("action").and_then(Value::as_str),
            ) {
                capabilities.0.insert("config.rollback".into());
            } else {
                capabilities.0.remove("config.rollback");
            }
        }
        capabilities
    }

    async fn discover(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.validate_target(request)?;
        let state = self.collect_state(&request.requested_capabilities).await?;
        Ok(AdapterResult {
            data: normalize_linux_state_for_mtu_target(
                state,
                request.target.get("interface").and_then(Value::as_str),
            ),
            metadata: json!({"adapter": self.id(), "protocol": "iproute2", "read_only": true}),
        })
    }

    async fn get_state(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.discover(request).await
    }

    async fn plan(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.validate_target(request)?;
        let arguments = self.validated_operation(request).await?;
        Ok(AdapterResult {
            data: json!({
                "success": true,
                "adapter": self.id(),
                "resource_id": request.resource_id,
                "command_preview": arguments,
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
        #[cfg(not(test))]
        {
            let _ = (request, authorization);
            return Err(AdapterError::new(
                "device_agent_required",
                "Direct Linux Native mutation is disabled; use the Resource-fenced Device Agent execution path",
                false,
            ));
        }
        #[cfg(test)]
        {
            self.validate_target(request)?;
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
    }

    async fn apply_with_fencing(
        &self,
        request: &AdapterRequest,
        fencing: &DeviceCommandFence,
        authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        if fencing.phase != "apply" {
            return Err(AdapterError::new(
                "invalid_device_fence",
                "Apply requires an Apply command fence",
                false,
            ));
        }
        let intent = Self::apply_agent_intent(&request.target)?;
        self.execute_device_agent_command(request, fencing, authorization, intent)
            .await
    }

    async fn verify(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.validate_target(request)?;
        let state = self
            .collect_state(&CapabilitySet::new([
                "discovery.interfaces",
                "discovery.addresses",
                "discovery.vlans",
            ]))
            .await?;
        let observed = normalize_linux_state(state);
        let data = verify_linux_desired_state(&request.target, &observed, request.resource_id)?;
        let matched = data
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(AdapterResult {
            data,
            metadata: json!({"adapter": self.id(), "verified": matched}),
        })
    }

    async fn backup_config(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.validate_target(request)?;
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
        #[cfg(not(test))]
        {
            let _ = (request, backup, authorization);
            return Err(AdapterError::new(
                "device_agent_required",
                "Direct Linux Native rollback is disabled; use the Resource-fenced Device Agent execution path",
                false,
            ));
        }
        #[cfg(test)]
        {
            self.validate_target(request)?;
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
            let prior_interfaces = backup
                .pointer("/state/interfaces")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    AdapterError::new(
                        "invalid_backup",
                        "backup does not contain interface state",
                        false,
                    )
                })?;
            let prior_interface = prior_interfaces
                .iter()
                .find(|item| item.get("ifname").and_then(Value::as_str) == Some(interface))
                .ok_or_else(|| {
                    AdapterError::new("invalid_backup", "interface is absent from backup", false)
                })?;
            let action = request
                .target
                .get("action")
                .and_then(Value::as_str)
                .ok_or_else(|| AdapterError::new("invalid_input", "action is required", false))?;
            match action {
                "set_mtu" | "set_link_state" => {
                    let mtu = prior_interface
                        .get("mtu")
                        .and_then(Value::as_u64)
                        .ok_or_else(|| {
                            AdapterError::new(
                                "invalid_backup",
                                "backup has no MTU for the interface",
                                false,
                            )
                        })?;
                    let flags = prior_interface
                        .get("flags")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let was_up = flags.iter().any(|flag| flag.as_str() == Some("UP"));
                    let args = vec![
                        "ip".to_owned(),
                        "link".to_owned(),
                        "set".to_owned(),
                        "dev".to_owned(),
                        interface.to_owned(),
                        "mtu".to_owned(),
                        mtu.to_string(),
                        if was_up { "up".into() } else { "down".into() },
                    ];
                    self.execute_ip(&args).await
                }
                "add_bridge_vlan" | "remove_bridge_vlan" => {
                    let vlan_id = request
                        .target
                        .get("vlan_id")
                        .and_then(Value::as_u64)
                        .filter(|vlan| (1..=4094).contains(vlan))
                        .ok_or_else(|| {
                            AdapterError::new(
                                "invalid_input",
                                "vlan_id must be between 1 and 4094",
                                false,
                            )
                        })?;
                    let prior_memberships = backup
                        .pointer("/state/bridge_vlans")
                        .and_then(Value::as_array)
                        .ok_or_else(|| {
                            AdapterError::new(
                                "invalid_backup",
                                "backup does not contain bridge VLAN state",
                                false,
                            )
                        })?;
                    let prior_present = prior_memberships
                        .iter()
                        .filter(|item| {
                            item.get("ifname").and_then(Value::as_str) == Some(interface)
                        })
                        .flat_map(|item| {
                            item.get("vlans")
                                .and_then(Value::as_array)
                                .into_iter()
                                .flatten()
                        })
                        .any(|item| {
                            item.get("vlan")
                                .or_else(|| item.get("vlan_id"))
                                .and_then(Value::as_u64)
                                == Some(vlan_id)
                        });
                    let observed = run_command(
                        &self.bridge_binary,
                        &["-j", "vlan", "show", "dev", interface],
                        COMMAND_TIMEOUT,
                    )
                    .await?;
                    let current: Value =
                        serde_json::from_slice(&observed.stdout).map_err(|_| {
                            AdapterError::new(
                                "invalid_adapter_output",
                                "bridge returned invalid VLAN JSON",
                                false,
                            )
                        })?;
                    let current_present = current
                        .as_array()
                        .into_iter()
                        .flatten()
                        .flat_map(|item| {
                            item.get("vlans")
                                .and_then(Value::as_array)
                                .into_iter()
                                .flatten()
                        })
                        .any(|item| {
                            item.get("vlan")
                                .or_else(|| item.get("vlan_id"))
                                .and_then(Value::as_u64)
                                == Some(vlan_id)
                        });
                    if current_present == prior_present {
                        return Ok(AdapterResult::new(
                            json!({"success":true,"restored":"bridge_vlan","interface":interface,"vlan_id":vlan_id}),
                        ));
                    }
                    let verb = if prior_present { "add" } else { "del" };
                    let args = vec![
                        "bridge".to_owned(),
                        "vlan".into(),
                        verb.into(),
                        "dev".into(),
                        interface.into(),
                        "vid".into(),
                        vlan_id.to_string(),
                    ];
                    self.execute_ip(&args).await
                }
                "set_bridge_vlan_filtering" => {
                    let prior = prior_interface
                        .pointer("/linkinfo/info_data/vlan_filtering")
                        .and_then(|value| {
                            value
                                .as_bool()
                                .or_else(|| value.as_u64().map(|enabled| enabled != 0))
                        })
                        .ok_or_else(|| {
                            AdapterError::new(
                                "invalid_backup",
                                "backup does not contain Bridge VLAN filtering state",
                                false,
                            )
                        })?;
                    let args = vec![
                        "ip".to_owned(),
                        "link".into(),
                        "set".into(),
                        "dev".into(),
                        interface.into(),
                        "type".into(),
                        "bridge".into(),
                        "vlan_filtering".into(),
                        if prior { "1".into() } else { "0".into() },
                    ];
                    self.execute_ip(&args).await
                }
                _ => Err(AdapterError::new(
                    "unsupported_rollback",
                    "rollback is not supported for this configuration action",
                    false,
                )),
            }
        }
    }

    async fn rollback_with_fencing(
        &self,
        request: &AdapterRequest,
        backup: &Value,
        fencing: &DeviceCommandFence,
        authorization: ApplyAuthorization,
    ) -> Result<AdapterResult, AdapterError> {
        if fencing.phase != "rollback" || fencing.compensates_operation_id.is_none() {
            return Err(AdapterError::new(
                "invalid_device_fence",
                "Rollback requires a compensating Rollback command fence",
                false,
            ));
        }
        let intent = Self::rollback_agent_intent(&request.target, backup)?;
        self.execute_device_agent_command(request, fencing, authorization, intent)
            .await
    }
}

impl LinuxNativeAdapter {
    async fn execute_device_agent_command(
        &self,
        request: &AdapterRequest,
        fencing: &DeviceCommandFence,
        authorization: ApplyAuthorization,
        intent: Value,
    ) -> Result<AdapterResult, AdapterError> {
        self.validate_target(request)?;
        if std::env::var("MARRON_ENABLE_DEVICE_AGENT_MUTATIONS").as_deref() != Ok("1") {
            return Err(AdapterError::new(
                "device_agent_mutations_disabled",
                "Linux Native Device Agent mutations require explicit MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1 opt-in until D.2-D verification passes",
                false,
            ));
        }
        if !authorization.approved || !authorization.change_allowed {
            return Err(AdapterError::new(
                "permission_denied",
                "configuration changes require an approved plan and Resource change permission",
                false,
            ));
        }
        if fencing.operation_run_id.is_nil()
            || fencing.operation_id.is_nil()
            || fencing.step_id.is_nil()
            || fencing.actor_principal_id.is_nil()
            || fencing.ownership_generation <= 0
            || !matches!(fencing.phase.as_str(), "apply" | "rollback")
            || (fencing.phase == "apply" && fencing.compensates_operation_id.is_some())
            || (fencing.phase == "rollback" && fencing.retries_operation_id.is_some())
            || fencing.retries_operation_id == Some(fencing.operation_id)
            || fencing.plan_digest.len() != 64
            || fencing.intent_digest.len() != 64
        {
            return Err(AdapterError::new(
                "invalid_device_fence",
                "Core supplied an invalid Device Agent operation identity or Resource generation",
                false,
            ));
        }
        let config = crate::device_agent::DeviceAgentClientConfig::load(
            request.tenant_id,
            request.resource_id,
        )
        .map_err(|error| AdapterError::new("device_agent_config", error, false))?;
        if config.device_identity != fencing.device_identity
            || config.device_epoch != fencing.device_epoch
        {
            return Err(AdapterError::new(
                "device_agent_enrollment_mismatch",
                "Device Agent enrollment identity changed after Core persisted the operation fence",
                false,
            ));
        }
        let encoded_intent = serde_json::to_vec(&intent).map_err(|_| {
            AdapterError::new(
                "invalid_device_intent",
                "could not encode Device Agent intent",
                false,
            )
        })?;
        let intent_digest = format!("{:x}", sha2::Sha256::digest(&encoded_intent));
        if intent_digest != fencing.intent_digest {
            return Err(AdapterError::new(
                "device_intent_digest_mismatch",
                "Adapter command intent differs from the immutable Core command record",
                false,
            ));
        }

        let issued_at = chrono::Utc::now();
        let envelope = crate::device_agent::DeviceCommandEnvelope {
            schema_version: 1,
            tenant_id: config.tenant_id,
            resource_id: config.resource_id,
            device_identity: config.device_identity,
            device_epoch: config.device_epoch,
            operation_run_id: fencing.operation_run_id,
            operation_id: fencing.operation_id,
            phase: fencing.phase.clone(),
            step_id: fencing.step_id,
            ownership_generation: fencing.ownership_generation,
            plan_digest: fencing.plan_digest.clone(),
            intent_digest: fencing.intent_digest.clone(),
            actor_principal_id: fencing.actor_principal_id,
            issued_at,
            expires_at: issued_at + chrono::Duration::minutes(5),
            compensates_operation_id: fencing.compensates_operation_id,
            retries_operation_id: fencing.retries_operation_id,
            request_signature: String::new(),
        };
        let status = crate::device_agent::submit_device_command(
            &config,
            crate::device_agent::DeviceCommandRequest { envelope, intent },
        )
        .await
        .map_err(|error| {
            if let Some(message) = error.strip_prefix("device_operation_not_accepted:") {
                AdapterError::new("device_command_not_accepted", message.trim(), false)
            } else {
                AdapterError::new("device_operation_indeterminate", error, true)
            }
        })?;

        match status.status.as_str() {
            "succeeded" => Ok(AdapterResult {
                data: json!({
                    "success": true,
                    "resource_id": request.resource_id,
                    "device_operation_id": status.operation_id,
                    "ownership_generation": status.ownership_generation,
                    "result_digest": status.result_digest,
                }),
                metadata: json!({
                    "adapter": self.id(),
                    "device_agent_status": status.status,
                    "device_epoch": status.device_epoch,
                }),
            }),
            "failed" => Err(AdapterError::new(
                "device_command_failed",
                status
                    .result_summary
                    .unwrap_or_else(|| "Device Agent rejected the command before dispatch".into()),
                false,
            )),
            other => Err(AdapterError::new(
                "device_operation_indeterminate",
                format!(
                    "Device Agent operation {} is {other}; Resource ownership must remain Indeterminate",
                    status.operation_id
                ),
                true,
            )),
        }
    }

    fn apply_agent_intent(target: &Value) -> Result<Value, AdapterError> {
        let action = target
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AdapterError::new("invalid_device_intent", "action is required", false)
            })?;
        let interface = target
            .get("interface")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AdapterError::new("invalid_device_intent", "interface is required", false)
            })?;
        let field = match action {
            "set_mtu" => "mtu",
            "set_link_state" => "state",
            "add_address" | "remove_address" => "address",
            "add_bridge_vlan" | "remove_bridge_vlan" => "vlan_id",
            "set_bridge_vlan_filtering" => "enabled",
            "set_bridge_port_membership" => {
                let mut intent = serde_json::Map::new();
                for field in ["action", "interface", "bridge_interface", "present"] {
                    let value = target.get(field).cloned().ok_or_else(|| {
                        AdapterError::new(
                            "invalid_device_intent",
                            format!("{field} is required for Bridge Port membership"),
                            false,
                        )
                    })?;
                    intent.insert(field.into(), value);
                }
                return Ok(Value::Object(intent));
            }
            "set_bridge_vlan_membership" => {
                let mut intent = serde_json::Map::new();
                for field in [
                    "action",
                    "interface",
                    "bridge_interface",
                    "vlan_id",
                    "present",
                    "tagged",
                    "pvid",
                ] {
                    let value = target.get(field).cloned().ok_or_else(|| {
                        AdapterError::new(
                            "invalid_device_intent",
                            format!("{field} is required for Bridge VLAN membership"),
                            false,
                        )
                    })?;
                    intent.insert(field.into(), value);
                }
                return Ok(Value::Object(intent));
            }
            _ => {
                return Err(AdapterError::new(
                    "unsupported_device_action",
                    "Linux Device Agent does not support this mutation action",
                    false,
                ));
            }
        };
        let value = target.get(field).cloned().ok_or_else(|| {
            AdapterError::new(
                "invalid_device_intent",
                "the mutation value is missing",
                false,
            )
        })?;
        let mut intent = serde_json::Map::new();
        intent.insert("action".into(), Value::String(action.to_owned()));
        intent.insert("interface".into(), Value::String(interface.to_owned()));
        intent.insert(field.into(), value);
        if action == "add_address" {
            for optional in ["scope", "label"] {
                if let Some(value) = target.get(optional) {
                    intent.insert(optional.into(), value.clone());
                }
            }
        }
        Ok(Value::Object(intent))
    }

    pub(crate) fn rollback_agent_intent(
        target: &Value,
        backup: &Value,
    ) -> Result<Value, AdapterError> {
        let action = target
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AdapterError::new("invalid_device_intent", "action is required", false)
            })?;
        let interface = target
            .get("interface")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AdapterError::new("invalid_device_intent", "interface is required", false)
            })?;
        let interfaces = backup
            .pointer("/state/interfaces")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                AdapterError::new("invalid_backup", "backup has no interface snapshot", false)
            })?;
        let previous = interfaces
            .iter()
            .find(|item| item.get("ifname").and_then(Value::as_str) == Some(interface))
            .ok_or_else(|| {
                AdapterError::new(
                    "invalid_backup",
                    "target interface is missing from backup",
                    false,
                )
            })?;
        if matches!(action, "add_address" | "remove_address") {
            let desired = validated_mutable_ip_cidr(target.get("address"))?;
            let prior_addresses = backup
                .pointer("/state/addresses")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    AdapterError::new(
                        "invalid_backup",
                        "backup does not contain address state required for Rollback",
                        false,
                    )
                })?;
            let mut matching = prior_addresses
                .iter()
                .filter(|item| item.get("ifname").and_then(Value::as_str) == Some(interface))
                .flat_map(|item| {
                    item.get("addr_info")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                })
                .filter(|item| address_record_matches(item, &desired));
            let prior = matching.next();
            if matching.next().is_some() {
                return Err(AdapterError::new(
                    "ambiguous_backup",
                    "backup contains more than one copy of the target address",
                    false,
                ));
            }
            let mut intent = serde_json::Map::new();
            intent.insert("interface".into(), json!(interface));
            intent.insert("address".into(), json!(desired));
            if action == "add_address" {
                if prior.is_some() {
                    return Err(AdapterError::new(
                        "invalid_backup",
                        "address existed before the approved Add, so Rollback cannot safely remove it",
                        false,
                    ));
                }
                intent.insert("action".into(), json!("remove_address"));
            } else {
                let prior = prior.ok_or_else(|| {
                    AdapterError::new(
                        "invalid_backup",
                        "removed address was absent from the approved backup",
                        false,
                    )
                })?;
                validate_static_address_record(prior)?;
                intent.insert("action".into(), json!("add_address"));
                if let Some(scope) = prior.get("scope") {
                    intent.insert("scope".into(), scope.clone());
                }
                if let Some(label) = prior.get("label") {
                    intent.insert("label".into(), label.clone());
                }
            }
            return Ok(Value::Object(intent));
        }
        let (field, value) = match action {
            "set_mtu" => (
                "mtu",
                previous.get("mtu").cloned().ok_or_else(|| {
                    AdapterError::new("invalid_backup", "previous MTU is missing", false)
                })?,
            ),
            "set_link_state" => {
                let flags = previous
                    .get("flags")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_backup",
                            "previous link flags are missing",
                            false,
                        )
                    })?;
                let state = if flags.iter().any(|flag| flag.as_str() == Some("UP")) {
                    "up"
                } else {
                    "down"
                };
                ("state", json!(state))
            }
            "set_bridge_vlan_filtering" => {
                let enabled = previous
                    .pointer("/linkinfo/info_data/vlan_filtering")
                    .and_then(|value| {
                        value
                            .as_bool()
                            .or_else(|| value.as_u64().map(|enabled| enabled != 0))
                    })
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_backup",
                            "backup does not contain Bridge VLAN filtering state",
                            false,
                        )
                    })?;
                ("enabled", json!(enabled))
            }
            "set_bridge_port_membership" => {
                let bridge_interface = target
                    .get("bridge_interface")
                    .and_then(Value::as_str)
                    .filter(|value| valid_interface_name(value) && *value != interface)
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_device_intent",
                            "Bridge Port Rollback requires a valid bridge_interface",
                            false,
                        )
                    })?;
                let requested_present =
                    target
                        .get("present")
                        .and_then(Value::as_bool)
                        .ok_or_else(|| {
                            AdapterError::new(
                                "invalid_device_intent",
                                "present must be a boolean",
                                false,
                            )
                        })?;
                let backup_interfaces = backup
                    .pointer("/state/interfaces")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_backup",
                            "backup has no interface snapshot",
                            false,
                        )
                    })?;
                let bridge_rows = backup_interfaces
                    .iter()
                    .filter(|item| {
                        item.get("ifname").and_then(Value::as_str) == Some(bridge_interface)
                            && item.pointer("/linkinfo/info_kind").and_then(Value::as_str)
                                == Some("bridge")
                    })
                    .count();
                let mut port_rows = backup_interfaces
                    .iter()
                    .filter(|item| item.get("ifname").and_then(Value::as_str) == Some(interface));
                let prior_port = port_rows.next().ok_or_else(|| {
                    AdapterError::new(
                        "invalid_backup",
                        "Port is missing from the pre-change backup",
                        false,
                    )
                })?;
                if port_rows.next().is_some() || bridge_rows != 1 {
                    return Err(AdapterError::new(
                        "invalid_backup",
                        "backup must contain exactly one selected Bridge and Port",
                        false,
                    ));
                }
                let prior_master = prior_port.get("master").and_then(Value::as_str);
                let prior_present = prior_master == Some(bridge_interface);
                if prior_master.is_some() && !prior_present {
                    return Err(AdapterError::new(
                        "invalid_backup",
                        "Port belonged to a different master before the approved change",
                        false,
                    ));
                }
                if prior_present == requested_present {
                    return Err(AdapterError::new(
                        "invalid_backup",
                        "backup Bridge membership does not represent the inverse of the approved change",
                        false,
                    ));
                }
                let restore_vlans = if prior_present {
                    bridge_port_vlan_restore_state(
                        required_bridge_port_vlan_snapshot(backup)?,
                        interface,
                    )?
                } else {
                    json!([])
                };
                let mut intent = serde_json::Map::new();
                intent.insert("action".into(), Value::String(action.to_owned()));
                intent.insert("interface".into(), Value::String(interface.to_owned()));
                intent.insert("bridge_interface".into(), json!(bridge_interface));
                intent.insert("present".into(), json!(prior_present));
                intent.insert("restore_vlans".into(), restore_vlans);
                return Ok(Value::Object(intent));
            }
            "set_bridge_vlan_membership" => {
                let bridge_interface = target
                    .get("bridge_interface")
                    .and_then(Value::as_str)
                    .filter(|value| valid_interface_name(value) && *value != interface)
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_device_intent",
                            "Bridge VLAN Rollback requires a valid bridge_interface",
                            false,
                        )
                    })?;
                let vlan_id = target
                    .get("vlan_id")
                    .and_then(Value::as_u64)
                    .filter(|value| (1..=4094).contains(value))
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_device_intent",
                            "valid vlan_id is required",
                            false,
                        )
                    })?;
                let backup_interfaces = backup
                    .pointer("/state/interfaces")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_backup",
                            "backup has no interface snapshot",
                            false,
                        )
                    })?;
                let bridge_exists = backup_interfaces.iter().any(|item| {
                    item.get("ifname").and_then(Value::as_str) == Some(bridge_interface)
                        && item.pointer("/linkinfo/info_kind").and_then(Value::as_str)
                            == Some("bridge")
                });
                let port_is_member = backup_interfaces.iter().any(|item| {
                    item.get("ifname").and_then(Value::as_str) == Some(interface)
                        && item.get("master").and_then(Value::as_str) == Some(bridge_interface)
                });
                if !bridge_exists || !port_is_member {
                    return Err(AdapterError::new(
                        "invalid_backup",
                        "backup does not prove the target port belonged to the selected Bridge",
                        false,
                    ));
                }
                let previous = bridge_vlan_membership_state(
                    backup.pointer("/state/bridge_vlans").ok_or_else(|| {
                        AdapterError::new(
                            "invalid_backup",
                            "backup does not contain Bridge VLAN membership state",
                            false,
                        )
                    })?,
                    interface,
                    vlan_id,
                )?;
                let bridge_vlan_state = backup
                    .pointer("/state/bridge_vlans")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        AdapterError::new(
                            "invalid_backup",
                            "backup does not contain Bridge VLAN membership state",
                            false,
                        )
                    })?;
                let mut previous_pvid_vlan_ids = Vec::new();
                for row in bridge_vlan_state
                    .iter()
                    .filter(|row| row.get("ifname").and_then(Value::as_str) == Some(interface))
                {
                    let entries = row.get("vlans").and_then(Value::as_array).ok_or_else(|| {
                        AdapterError::new(
                            "invalid_backup",
                            "Bridge VLAN Rollback port row has no VLAN list",
                            false,
                        )
                    })?;
                    for entry in entries {
                        let flags = match entry.get("flags") {
                            None | Some(Value::Null) => &[][..],
                            Some(Value::Array(flags)) => flags.as_slice(),
                            Some(_) => {
                                return Err(AdapterError::new(
                                    "invalid_backup",
                                    "Bridge VLAN Rollback backup has malformed VLAN flags",
                                    false,
                                ));
                            }
                        };
                        if flags.iter().any(|flag| flag.as_str() == Some("PVID")) {
                            let previous_pvid_vlan_id = entry
                                .get("vlan")
                                .or_else(|| entry.get("vlan_id"))
                                .and_then(Value::as_u64)
                                .filter(|value| (1..=4094).contains(value))
                                .ok_or_else(|| {
                                    AdapterError::new(
                                        "invalid_backup",
                                        "Bridge VLAN Rollback backup has an invalid previous PVID",
                                        false,
                                    )
                                })?;
                            if !flags
                                .iter()
                                .any(|flag| flag.as_str() == Some("Egress Untagged"))
                            {
                                return Err(AdapterError::new(
                                    "invalid_backup",
                                    "Bridge VLAN Rollback backup contains a tagged PVID",
                                    false,
                                ));
                            }
                            previous_pvid_vlan_ids.push(previous_pvid_vlan_id);
                        }
                    }
                }
                if previous_pvid_vlan_ids.len() > 1 {
                    return Err(AdapterError::new(
                        "invalid_backup",
                        "Bridge VLAN Rollback backup contains multiple PVID entries for one Port",
                        false,
                    ));
                }
                let (present, tagged, pvid) = match previous {
                    Some(previous) => (true, previous.tagged, previous.pvid),
                    None => (false, true, false),
                };
                let mut intent = serde_json::Map::new();
                intent.insert("action".into(), Value::String(action.to_owned()));
                intent.insert("interface".into(), Value::String(interface.to_owned()));
                intent.insert(
                    "bridge_interface".into(),
                    Value::String(bridge_interface.to_owned()),
                );
                intent.insert("vlan_id".into(), json!(vlan_id));
                intent.insert("present".into(), json!(present));
                intent.insert("tagged".into(), json!(tagged));
                intent.insert("pvid".into(), json!(pvid));
                if let Some(previous_pvid_vlan_id) = previous_pvid_vlan_ids
                    .first()
                    .copied()
                    .filter(|previous_pvid_vlan_id| *previous_pvid_vlan_id != vlan_id)
                {
                    intent.insert("previous_pvid_vlan_id".into(), json!(previous_pvid_vlan_id));
                }
                return Ok(Value::Object(intent));
            }
            _ => {
                return Err(AdapterError::new(
                    "unsupported_device_rollback",
                    "Device Agent Rollback supports MTU, link-state, and Bridge VLAN filtering restoration only",
                    false,
                ));
            }
        };
        let mut intent = serde_json::Map::new();
        intent.insert("action".into(), Value::String(action.to_owned()));
        intent.insert("interface".into(), Value::String(interface.to_owned()));
        intent.insert(field.into(), value);
        Ok(Value::Object(intent))
    }
}

fn validated_ip_cidr(value: Option<&Value>) -> Result<String, AdapterError> {
    let value = value
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::new("invalid_input", "address must be an IP prefix", false))?;
    let (address, prefix) = value.split_once('/').ok_or_else(|| {
        AdapterError::new(
            "invalid_input",
            "address must include a prefix length",
            false,
        )
    })?;
    let parsed: std::net::IpAddr = address.parse().map_err(|_| {
        AdapterError::new(
            "invalid_input",
            "address must contain a valid IPv4 or IPv6 address",
            false,
        )
    })?;
    let prefix: u8 = prefix.parse().map_err(|_| {
        AdapterError::new("invalid_input", "address prefix length is invalid", false)
    })?;
    let maximum = if parsed.is_ipv4() { 32 } else { 128 };
    if prefix > maximum {
        return Err(AdapterError::new(
            "invalid_input",
            "address prefix length is out of range",
            false,
        ));
    }
    Ok(format!("{parsed}/{prefix}"))
}

fn validated_mutable_ip_cidr(value: Option<&Value>) -> Result<String, AdapterError> {
    let canonical = validated_ip_cidr(value)?;
    let (host, prefix) = canonical.split_once('/').expect("validated CIDR");
    let address: IpAddr = host.parse().expect("validated IP address");
    let prefix: u8 = prefix.parse().expect("validated prefix length");
    let invalid = match address {
        IpAddr::V4(address) => {
            let raw = u32::from(address);
            let unusable_subnet_endpoint = if prefix <= 30 {
                let mask = if prefix == 0 {
                    0
                } else {
                    u32::MAX << (32 - prefix)
                };
                let network = raw & mask;
                let broadcast = network | !mask;
                raw == network || raw == broadcast
            } else {
                false
            };
            address.is_unspecified()
                || address.is_loopback()
                || address.is_multicast()
                || address.is_broadcast()
                || address.octets()[0] == 0
                || address.octets()[0] >= 240
                || unusable_subnet_endpoint
        }
        IpAddr::V6(address) => {
            let segments = address.segments();
            address.is_unspecified()
                || address.is_loopback()
                || address.is_multicast()
                || (segments[0] & 0xffc0) == 0xfec0
                || (segments[..5].iter().all(|segment| *segment == 0)
                    && matches!(segments[5], 0 | 0xffff))
        }
    };
    if invalid {
        return Err(AdapterError::new(
            "unsupported_address_scope",
            "unspecified, loopback, subnet network, broadcast, and multicast addresses cannot be mutated",
            false,
        ));
    }
    Ok(canonical)
}

pub(crate) fn address_record_matches(record: &Value, expected_cidr: &str) -> bool {
    let Some(local) = record.get("local").and_then(Value::as_str) else {
        return false;
    };
    let Some(prefix) = record.get("prefixlen").and_then(Value::as_u64) else {
        return false;
    };
    let Ok(actual_ip) = local.parse::<IpAddr>() else {
        return false;
    };
    let Some((expected_host, expected_prefix)) = expected_cidr.split_once('/') else {
        return false;
    };
    let Ok(expected_ip) = expected_host.parse::<IpAddr>() else {
        return false;
    };
    let Ok(expected_prefix) = expected_prefix.parse::<u8>() else {
        return false;
    };
    actual_ip == expected_ip
        && prefix == u64::from(expected_prefix)
        && actual_ip.is_ipv4() == expected_ip.is_ipv4()
}

pub(crate) fn validate_static_address_record(record: &Value) -> Result<(), AdapterError> {
    if record.get("peer").is_some() {
        return Err(AdapterError::new(
            "peer_address_protected",
            "point-to-point peer addresses cannot be removed because their peer configuration is outside this mutation contract",
            false,
        ));
    }
    if record.get("dynamic").and_then(Value::as_bool) == Some(true) {
        return Err(AdapterError::new(
            "dynamic_address_protected",
            "DHCP or dynamically managed addresses cannot be changed by this operation",
            false,
        ));
    }
    if record
        .get("protocol")
        .and_then(Value::as_str)
        .is_some_and(|protocol| !matches!(protocol, "static" | "kernel"))
    {
        return Err(AdapterError::new(
            "dynamic_address_protected",
            "addresses learned through DHCP, Router Advertisement, or another dynamic protocol cannot be changed",
            false,
        ));
    }
    if record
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
        return Err(AdapterError::new(
            "transient_address_protected",
            "temporary, tentative, deprecated, or DAD-failed addresses cannot be changed",
            false,
        ));
    }
    let local = record
        .get("local")
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<IpAddr>().ok())
        .ok_or_else(|| {
            AdapterError::new(
                "invalid_address_record",
                "observed address record has no valid local address",
                false,
            )
        })?;
    let expected_scope = match local {
        IpAddr::V4(address) if address.is_link_local() => "link",
        IpAddr::V6(address) if (address.segments()[0] & 0xffc0) == 0xfe80 => "link",
        _ => "global",
    };
    if record.get("scope").and_then(Value::as_str) != Some(expected_scope) {
        return Err(AdapterError::new(
            "unsupported_address_scope",
            "observed address has a nonstandard scope that this mutation cannot preserve",
            false,
        ));
    }
    if let Some(broadcast) = record.get("broadcast").and_then(Value::as_str) {
        let local = record
            .get("local")
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<std::net::Ipv4Addr>().ok());
        let prefix = record
            .get("prefixlen")
            .and_then(Value::as_u64)
            .filter(|prefix| *prefix <= 32);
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
        if expected
            .is_none_or(|expected| broadcast.parse::<std::net::Ipv4Addr>().ok() != Some(expected))
        {
            return Err(AdapterError::new(
                "custom_broadcast_protected",
                "a custom IPv4 broadcast value cannot be preserved by the approved inverse command",
                false,
            ));
        }
    }
    for lifetime in ["valid_life_time", "preferred_life_time"] {
        if record.get(lifetime).is_some_and(|value| {
            value.as_str().is_some_and(|text| text != "forever")
                || value
                    .as_u64()
                    .is_some_and(|seconds| seconds != u64::from(u32::MAX))
                || (value.as_str().is_none() && value.as_u64().is_none())
        }) {
            return Err(AdapterError::new(
                "finite_lifetime_address_protected",
                "addresses with finite lifetimes cannot be changed by this operation",
                false,
            ));
        }
    }
    Ok(())
}

fn verify_linux_desired_state(
    target: &Value,
    observed: &Value,
    resource_id: Uuid,
) -> Result<Value, AdapterError> {
    let interface = target
        .get("interface")
        .and_then(Value::as_str)
        .filter(|name| valid_interface_name(name))
        .ok_or_else(|| AdapterError::new("invalid_input", "valid interface is required", false))?;
    let action = target
        .get("action")
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::new("invalid_input", "action is required", false))?;
    let interface_state = observed
        .get("interfaces")
        .and_then(Value::as_array)
        .and_then(|items| {
            items
                .iter()
                .find(|item| item.get("name").and_then(Value::as_str) == Some(interface))
        });
    let mut field = action.to_owned();
    let (expected, actual, matches, error) = match action {
        "set_mtu" => {
            let expected = target
                .get("mtu")
                .and_then(Value::as_u64)
                .filter(|value| (576..=65_535).contains(value))
                .ok_or_else(|| {
                    AdapterError::new("invalid_input", "valid MTU is required", false)
                })?;
            let actual = interface_state.and_then(|item| item.get("mtu")).cloned();
            let matches = actual.as_ref() == Some(&json!(expected));
            (
                json!(expected),
                actual,
                matches,
                if interface_state.is_none() {
                    Some("the requested interface does not exist")
                } else if !matches {
                    Some("observed MTU differs from the requested MTU")
                } else {
                    None
                },
            )
        }
        "set_link_state" => {
            let state = target
                .get("state")
                .and_then(Value::as_str)
                .filter(|state| matches!(*state, "up" | "down"))
                .ok_or_else(|| {
                    AdapterError::new("invalid_input", "link state must be up or down", false)
                })?;
            let actual_up = interface_state
                .and_then(|item| item.get("flags"))
                .and_then(Value::as_array)
                .is_some_and(|flags| flags.iter().any(|flag| flag.as_str() == Some("UP")));
            let actual = interface_state.map(|_| if actual_up { "up" } else { "down" });
            let matches = actual == Some(state);
            field = "link_state".into();
            (
                json!(state),
                actual.map(Value::from),
                matches,
                if interface_state.is_none() {
                    Some("the requested interface does not exist")
                } else if !matches {
                    Some("observed link state differs from the requested state")
                } else {
                    None
                },
            )
        }
        "add_address" | "remove_address" => {
            let expected = validated_mutable_ip_cidr(target.get("address"))?;
            let mut present = false;
            let mut protected = false;
            for record in observed
                .get("addresses")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter(|item| item.get("ifname").and_then(Value::as_str) == Some(interface))
            {
                for address in record
                    .get("addr_info")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    if address_record_matches(address, &expected) {
                        present = true;
                        protected |= validate_static_address_record(address).is_err();
                    }
                }
            }
            let expected_present = action == "add_address";
            let matches = present == expected_present && !protected;
            field = "addresses".into();
            (
                json!({"cidr":expected,"present":expected_present}),
                Some(json!({"present":present,"protected":protected})),
                matches,
                if interface_state.is_none() {
                    Some("the requested interface does not exist")
                } else if protected {
                    Some(
                        "the observed address is dynamic or has transient state and is not eligible for mutation",
                    )
                } else if !matches {
                    Some(
                        "observed address presence differs from the requested add or remove operation",
                    )
                } else {
                    None
                },
            )
        }
        "add_bridge_vlan" | "remove_bridge_vlan" => {
            let vlan = target
                .get("vlan_id")
                .and_then(Value::as_u64)
                .filter(|vlan| (1..=4094).contains(vlan))
                .ok_or_else(|| {
                    AdapterError::new("invalid_input", "vlan_id must be between 1 and 4094", false)
                })?;
            let present = observed
                .get("bridge_vlans")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter(|item| item.get("ifname").and_then(Value::as_str) == Some(interface))
                .flat_map(|item| {
                    item.get("vlans")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                })
                .any(|item| {
                    item.get("vlan")
                        .or_else(|| item.get("vlan_id"))
                        .and_then(Value::as_u64)
                        == Some(vlan)
                });
            let expected_present = action == "add_bridge_vlan";
            let matches = present == expected_present;
            field = "bridge_vlans".into();
            (
                json!({"vlan_id":vlan,"present":expected_present}),
                Some(json!({"vlan_id":vlan,"present":present})),
                matches,
                if interface_state.is_none() {
                    Some("the requested interface does not exist")
                } else if !matches {
                    Some("bridge VLAN membership differs from the requested state")
                } else {
                    None
                },
            )
        }
        "set_bridge_vlan_membership" => {
            let bridge_interface = target
                .get("bridge_interface")
                .and_then(Value::as_str)
                .filter(|name| valid_interface_name(name) && *name != interface)
                .ok_or_else(|| {
                    AdapterError::new(
                        "invalid_input",
                        "a valid bridge_interface is required",
                        false,
                    )
                })?;
            let vlan_id = target
                .get("vlan_id")
                .and_then(Value::as_u64)
                .filter(|value| (1..=4094).contains(value))
                .ok_or_else(|| {
                    AdapterError::new("invalid_input", "vlan_id must be between 1 and 4094", false)
                })?;
            let expected_present =
                target
                    .get("present")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        AdapterError::new("invalid_input", "present must be a boolean", false)
                    })?;
            let expected_tagged =
                target
                    .get("tagged")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        AdapterError::new("invalid_input", "tagged must be a boolean", false)
                    })?;
            let expected_pvid = target.get("pvid").and_then(Value::as_bool).ok_or_else(|| {
                AdapterError::new("invalid_input", "pvid must be a boolean", false)
            })?;
            if (expected_pvid && expected_tagged) || (!expected_tagged && !expected_present) {
                return Err(AdapterError::new(
                    "invalid_input",
                    "PVID must be untagged, and an absent membership cannot carry VLAN flags",
                    false,
                ));
            }
            let bridge_state = observed
                .get("interfaces")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .find(|item| item.get("name").and_then(Value::as_str) == Some(bridge_interface));
            let bridge_valid = bridge_state.is_some_and(|bridge| {
                bridge.get("kind").and_then(Value::as_str) == Some("bridge")
                    && bridge.pointer("/info/vlan_filtering").and_then(|value| {
                        value
                            .as_bool()
                            .or_else(|| value.as_u64().map(|enabled| enabled != 0))
                    }) == Some(true)
            });
            let port_valid = interface_state.is_some_and(|port| {
                port.get("master").and_then(Value::as_str) == Some(bridge_interface)
            });
            let actual_membership = bridge_vlan_membership_state(
                observed.get("bridge_vlans").unwrap_or(&Value::Null),
                interface,
                vlan_id,
            )?;
            let actual_present = actual_membership.is_some();
            let flags_match = actual_membership.is_some_and(|state| {
                state.tagged == expected_tagged && state.pvid == expected_pvid
            });
            let matches = bridge_valid
                && port_valid
                && actual_present == expected_present
                && (!expected_present || flags_match);
            field = "bridge_vlan_membership".into();
            (
                json!({
                    "bridge_interface":bridge_interface,
                    "vlan_id":vlan_id,
                    "present":expected_present,
                    "tagged":expected_tagged,
                    "pvid":expected_pvid
                }),
                Some(json!({
                    "bridge_valid":bridge_valid,
                    "port_is_member":port_valid,
                    "vlan_id":vlan_id,
                    "present":actual_present,
                    "tagged":actual_membership.map(|state| state.tagged),
                    "pvid":actual_membership.map(|state| state.pvid)
                })),
                matches,
                if !bridge_valid {
                    Some("the selected interface is not a VLAN-filtering Bridge")
                } else if !port_valid {
                    Some("the target interface is not a member of the selected Bridge")
                } else if !matches {
                    Some(
                        "Bridge VLAN membership, tagged state, or PVID differs from the requested state",
                    )
                } else {
                    None
                },
            )
        }
        "set_bridge_vlan_filtering" => {
            let enabled = target
                .get("enabled")
                .and_then(Value::as_bool)
                .ok_or_else(|| {
                    AdapterError::new("invalid_input", "enabled must be a boolean", false)
                })?;
            let actual = interface_state
                .and_then(|item| item.pointer("/info/vlan_filtering"))
                .and_then(|value| {
                    value
                        .as_bool()
                        .or_else(|| value.as_u64().map(|enabled| enabled != 0))
                });
            let matches = actual == Some(enabled);
            field = "vlan_filtering".into();
            (
                json!(enabled),
                actual.map(Value::Bool),
                matches,
                if interface_state.is_none() {
                    Some("the requested interface does not exist")
                } else if actual.is_none() {
                    Some("the observed Bridge VLAN filtering state is unavailable")
                } else if !matches {
                    Some("Bridge VLAN filtering differs from the requested state")
                } else {
                    None
                },
            )
        }
        "set_bridge_port_membership" => {
            let bridge_interface = target
                .get("bridge_interface")
                .and_then(Value::as_str)
                .filter(|name| valid_interface_name(name) && *name != interface)
                .ok_or_else(|| {
                    AdapterError::new(
                        "invalid_input",
                        "a valid bridge_interface is required",
                        false,
                    )
                })?;
            let expected_present =
                target
                    .get("present")
                    .and_then(Value::as_bool)
                    .ok_or_else(|| {
                        AdapterError::new("invalid_input", "present must be a boolean", false)
                    })?;
            let bridge_state = observed
                .get("interfaces")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .find(|item| item.get("name").and_then(Value::as_str) == Some(bridge_interface));
            let bridge_valid = bridge_state
                .is_some_and(|item| item.get("kind").and_then(Value::as_str) == Some("bridge"));
            let bridge_vlans_available = observed
                .get("bridge_vlans_available")
                .and_then(Value::as_bool)
                == Some(true);
            let port_vlans = if bridge_vlans_available {
                Some(bridge_port_vlan_restore_state(
                    observed.get("bridge_vlans").unwrap_or(&Value::Null),
                    interface,
                )?)
            } else {
                None
            };
            let leave_vlan_state_valid = expected_present
                || port_vlans
                    .as_ref()
                    .and_then(Value::as_array)
                    .is_some_and(Vec::is_empty);
            let actual_master = interface_state
                .and_then(|item| item.get("master"))
                .and_then(Value::as_str);
            let matches = bridge_vlans_available
                && leave_vlan_state_valid
                && bridge_valid
                && interface_state.is_some()
                && if expected_present {
                    actual_master == Some(bridge_interface)
                } else {
                    actual_master.is_none()
                };
            field = "bridge_port_membership".into();
            (
                json!({"bridge_interface":bridge_interface,"present":expected_present}),
                Some(json!({
                    "bridge_valid":bridge_valid,
                    "bridge_vlans_available":bridge_vlans_available,
                    "port_vlan_count":port_vlans.as_ref().and_then(Value::as_array).map(Vec::len),
                    "master":actual_master
                })),
                matches,
                if !bridge_valid {
                    Some("the selected Bridge does not exist in the observed state")
                } else if interface_state.is_none() {
                    Some("the selected Port does not exist in the observed state")
                } else if !bridge_vlans_available {
                    Some(
                        "Bridge VLAN state is unavailable, so Port membership cannot be verified safely",
                    )
                } else if !leave_vlan_state_valid {
                    Some("Bridge Port Leave left VLAN memberships on a detached Port")
                } else if !matches {
                    Some("the Port master differs from the requested Bridge membership")
                } else {
                    None
                },
            )
        }
        _ => {
            return Err(AdapterError::new(
                "unsupported_verification",
                "the adapter does not support verification for this configuration action",
                false,
            ));
        }
    };
    Ok(json!({
        "success": matches,
        "target": {"resource_id": resource_id, "interface": interface, "field": field},
        "expected": expected,
        "actual": actual,
        "matches": matches,
        "error": error,
        "observed_state": observed,
    }))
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
        "bridge_vlans_available": raw.get("bridge_vlans_available").and_then(Value::as_bool),
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BridgeVlanMembershipState {
    tagged: bool,
    pvid: bool,
}

fn bridge_vlan_membership_state(
    bridge_vlans: &Value,
    interface: &str,
    vlan_id: u64,
) -> Result<Option<BridgeVlanMembershipState>, AdapterError> {
    let rows = bridge_vlans.as_array().ok_or_else(|| {
        AdapterError::new(
            "invalid_adapter_output",
            "Bridge VLAN membership snapshot must be an array",
            false,
        )
    })?;
    let mut interface_rows = rows
        .iter()
        .filter(|row| row.get("ifname").and_then(Value::as_str) == Some(interface));
    let Some(row) = interface_rows.next() else {
        return Ok(None);
    };
    if interface_rows.next().is_some() {
        return Err(AdapterError::new(
            "ambiguous_bridge_vlan_state",
            "Bridge VLAN snapshot contains duplicate rows for the target interface",
            false,
        ));
    }
    let vlans = row.get("vlans").and_then(Value::as_array).ok_or_else(|| {
        AdapterError::new(
            "invalid_adapter_output",
            "Bridge VLAN interface row has no VLAN array",
            false,
        )
    })?;
    let mut matching = vlans.iter().filter(|entry| {
        entry
            .get("vlan")
            .or_else(|| entry.get("vlan_id"))
            .and_then(Value::as_u64)
            == Some(vlan_id)
    });
    let Some(entry) = matching.next() else {
        return Ok(None);
    };
    if matching.next().is_some() {
        return Err(AdapterError::new(
            "ambiguous_bridge_vlan_state",
            "Bridge VLAN snapshot contains duplicate membership entries",
            false,
        ));
    }
    let flags = match entry.get("flags") {
        None | Some(Value::Null) => &[][..],
        Some(Value::Array(flags)) => flags.as_slice(),
        Some(_) => {
            return Err(AdapterError::new(
                "invalid_adapter_output",
                "Bridge VLAN flags must be an array when present",
                false,
            ));
        }
    };
    let untagged = flags
        .iter()
        .any(|flag| flag.as_str() == Some("Egress Untagged"));
    let pvid = flags.iter().any(|flag| flag.as_str() == Some("PVID"));
    Ok(Some(BridgeVlanMembershipState {
        tagged: !untagged,
        pvid,
    }))
}

fn bridge_port_vlan_restore_state(
    bridge_vlans: &Value,
    interface: &str,
) -> Result<Value, AdapterError> {
    let rows = bridge_vlans.as_array().ok_or_else(|| {
        AdapterError::new(
            "invalid_backup",
            "Bridge VLAN backup must be an array",
            false,
        )
    })?;
    let mut matching = rows
        .iter()
        .filter(|row| row.get("ifname").and_then(Value::as_str) == Some(interface));
    let Some(row) = matching.next() else {
        return Ok(json!([]));
    };
    if matching.next().is_some() {
        return Err(AdapterError::new(
            "invalid_backup",
            "Bridge VLAN backup contains duplicate rows for the Port",
            false,
        ));
    }
    let entries = row.get("vlans").and_then(Value::as_array).ok_or_else(|| {
        AdapterError::new(
            "invalid_backup",
            "Bridge VLAN backup Port row has no VLAN list",
            false,
        )
    })?;
    if entries.len() > 4094 {
        return Err(AdapterError::new(
            "invalid_backup",
            "Bridge VLAN backup exceeds the supported membership count",
            false,
        ));
    }
    let mut restored = Vec::with_capacity(entries.len());
    let mut vlan_ids = BTreeSet::new();
    let mut pvid_count = 0;
    for entry in entries {
        let vlan_id = entry
            .get("vlan")
            .or_else(|| entry.get("vlan_id"))
            .and_then(Value::as_u64)
            .filter(|value| (1..=4094).contains(value))
            .ok_or_else(|| {
                AdapterError::new(
                    "invalid_backup",
                    "Bridge VLAN backup has an invalid VLAN ID",
                    false,
                )
            })?;
        if !vlan_ids.insert(vlan_id) {
            return Err(AdapterError::new(
                "invalid_backup",
                "Bridge VLAN backup contains duplicate VLAN entries",
                false,
            ));
        }
        let flags = match entry.get("flags") {
            None | Some(Value::Null) => &[][..],
            Some(Value::Array(flags)) => flags.as_slice(),
            Some(_) => {
                return Err(AdapterError::new(
                    "invalid_backup",
                    "Bridge VLAN backup flags are malformed",
                    false,
                ));
            }
        };
        if flags
            .iter()
            .any(|flag| !matches!(flag.as_str(), Some("PVID" | "Egress Untagged")))
        {
            return Err(AdapterError::new(
                "invalid_backup",
                "Bridge VLAN backup contains flags that this Rollback cannot preserve",
                false,
            ));
        }
        let pvid = flags.iter().any(|flag| flag.as_str() == Some("PVID"));
        let tagged = !flags
            .iter()
            .any(|flag| flag.as_str() == Some("Egress Untagged"));
        if pvid && tagged {
            return Err(AdapterError::new(
                "invalid_backup",
                "Bridge VLAN backup contains a tagged PVID",
                false,
            ));
        }
        pvid_count += usize::from(pvid);
        restored.push(json!({"vlan_id":vlan_id,"tagged":tagged,"pvid":pvid}));
    }
    if pvid_count > 1 {
        return Err(AdapterError::new(
            "invalid_backup",
            "Bridge VLAN backup contains multiple PVID entries for the Port",
            false,
        ));
    }
    Ok(Value::Array(restored))
}

fn required_bridge_port_vlan_snapshot(backup: &Value) -> Result<&Value, AdapterError> {
    if backup
        .pointer("/state/bridge_vlans_available")
        .and_then(Value::as_bool)
        != Some(true)
    {
        return Err(AdapterError::new(
            "invalid_backup",
            "backup does not prove that Bridge VLAN state was readable, so Port Rollback is unsafe",
            false,
        ));
    }
    backup
        .pointer("/state/bridge_vlans")
        .filter(|value| value.is_array())
        .ok_or_else(|| {
            AdapterError::new(
                "invalid_backup",
                "backup does not contain a valid Bridge VLAN snapshot",
                false,
            )
        })
}

fn bridge_port_addresses_are_link_local(addresses: &Value) -> bool {
    addresses.as_array().is_some_and(|records| {
        records.iter().all(|record| {
            record
                .get("addr_info")
                .and_then(Value::as_array)
                .is_some_and(|entries| {
                    entries.iter().all(|entry| {
                        let link_local = entry
                            .get("local")
                            .and_then(Value::as_str)
                            .and_then(|value| value.parse::<IpAddr>().ok())
                            .is_some_and(|address| match address {
                                IpAddr::V4(address) => address.is_link_local(),
                                IpAddr::V6(address) => (address.segments()[0] & 0xffc0) == 0xfe80,
                            });
                        link_local && entry.get("scope").and_then(Value::as_str) == Some("link")
                    })
                })
        })
    })
}

fn bridge_port_routes_are_link_local(routes: &Value) -> bool {
    routes.as_array().is_some_and(|entries| {
        entries.iter().all(|entry| {
            if matches!(
                entry.get("type").and_then(Value::as_str),
                Some("local" | "multicast")
            ) {
                return true;
            }
            let destination = entry
                .get("dst")
                .and_then(Value::as_str)
                .and_then(|value| value.split('/').next())
                .and_then(|value| value.parse::<IpAddr>().ok());
            let link_local = destination.is_some_and(|address| match address {
                IpAddr::V4(address) => address.is_link_local(),
                IpAddr::V6(address) => (address.segments()[0] & 0xffc0) == 0xfe80,
            });
            link_local
                && entry
                    .get("scope")
                    .and_then(Value::as_str)
                    .is_none_or(|scope| scope == "link")
        })
    })
}

/// Add the resource-level Desired State projection only when the Discovery
/// Authorization selects exactly one interface. The canonical Drift field
/// `/network/mtu` is sourced from that interface's normalized `/mtu` field;
/// the full `/interfaces` array remains available as immutable evidence.
fn normalize_linux_state_for_mtu_target(raw: Value, interface_name: Option<&str>) -> Value {
    let mut normalized = normalize_linux_state(raw);
    let Some(interface_name) = interface_name else {
        return normalized;
    };
    let Some(interfaces) = normalized.get("interfaces").and_then(Value::as_array) else {
        return normalized;
    };
    let mut matching = interfaces
        .iter()
        .filter(|interface| interface.get("name").and_then(Value::as_str) == Some(interface_name));
    let Some(interface) = matching.next() else {
        return normalized;
    };
    if matching.next().is_some() {
        return normalized;
    }
    let Some(mtu) = interface.get("mtu").and_then(Value::as_u64) else {
        return normalized;
    };
    if !normalized.get("network").is_some_and(Value::is_object) {
        normalized["network"] = json!({});
    }
    normalized["network"]["mtu"] = json!(mtu);
    normalized
}

fn supports_device_agent_rollback_action(action: Option<&str>) -> bool {
    matches!(
        action,
        Some(
            "set_mtu"
                | "set_link_state"
                | "set_bridge_port_membership"
                | "set_bridge_vlan_filtering"
                | "set_bridge_vlan_membership"
                | "add_address"
                | "remove_address"
        )
    )
}

fn valid_interface_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 15
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
}

#[cfg(test)]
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
    #[cfg(test)]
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
        #[cfg(test)]
        status_code: output.status.code().unwrap_or(0),
    })
}

struct TemporaryCredentialFile(PathBuf);

struct TemporaryDirectory(PathBuf);

impl Drop for TemporaryDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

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

fn create_credential_file(
    credential: Option<&crate::vault::SecretValue>,
) -> Result<Option<TemporaryCredentialFile>, AdapterError> {
    let Some(credential) = credential else {
        return Ok(None);
    };
    if !credential.expose().is_object() {
        return Err(AdapterError::new(
            "invalid_credential",
            "Ansible credentials must be an object",
            false,
        ));
    }
    create_credential_file_payload(credential.expose()).map(Some)
}

fn create_credential_file_payload(value: &Value) -> Result<TemporaryCredentialFile, AdapterError> {
    let path = TemporaryCredentialFile(
        std::env::temp_dir().join(format!("marron-ansible-vars-{}.json", Uuid::new_v4())),
    );
    let payload = Zeroizing::new(serde_json::to_vec(value).map_err(|_| {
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
    file.write_all(&payload).map_err(|_| {
        AdapterError::new(
            "credential_file_failed",
            "could not write the temporary Ansible credential file",
            false,
        )
    })?;
    drop(file);
    Ok(path)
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

    fn ansible_binary(&self) -> PathBuf {
        self.binary
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(|parent| parent.join("ansible"))
            .filter(|candidate| candidate.is_file())
            .unwrap_or_else(|| PathBuf::from("ansible"))
    }

    fn validated_host(&self, target: &Value) -> Result<(PathBuf, String), AdapterError> {
        let inventory = self.validated_file(target, "inventory")?;
        let host = target
            .get("limit")
            .and_then(Value::as_str)
            .filter(|value| {
                !value.is_empty()
                    && value.len() <= 255
                    && value
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
            })
            .ok_or_else(|| {
                AdapterError::new(
                    "invalid_input",
                    "limit must identify exactly one inventory host",
                    false,
                )
            })?;
        // Never ask Ansible to enumerate the inventory. Dynamic inventory
        // scripts and plugins are executable code. Accept only a
        // deliberately small, static INI subset and resolve the selected host
        // locally before any Adapter command is started.
        let contents = std::fs::read_to_string(&inventory).map_err(|_| {
            AdapterError::new(
                "invalid_input",
                "Ansible inventory is not readable UTF-8",
                false,
            )
        })?;
        if contents.len() > MAX_COMMAND_OUTPUT {
            return Err(AdapterError::new(
                "invalid_input",
                "Ansible inventory exceeds the 2 MiB limit",
                false,
            ));
        }
        let mut hosts = BTreeMap::<String, BTreeMap<String, String>>::new();
        for line in contents.lines() {
            let line = line.split(['#', ';']).next().unwrap_or_default().trim();
            if line.is_empty() {
                continue;
            }
            if line.starts_with('[') && line.ends_with(']') {
                let group = &line[1..line.len() - 1];
                if group.is_empty()
                    || !group
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
                {
                    return Err(AdapterError::new(
                        "invalid_input",
                        "Ansible inventory must use simple static INI groups",
                        false,
                    ));
                }
                continue;
            }
            let mut fields = line.split_whitespace();
            let Some(alias) = fields.next() else {
                continue;
            };
            if !alias
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
                || alias.starts_with('-')
            {
                return Err(AdapterError::new(
                    "invalid_input",
                    "Ansible inventory contains a host or directive outside the supported static INI format",
                    false,
                ));
            }
            let mut variables = BTreeMap::new();
            for variable in fields {
                let Some((key, value)) = variable.split_once('=') else {
                    return Err(AdapterError::new(
                        "invalid_input",
                        "Ansible inventory host variables must use key=value syntax",
                        false,
                    ));
                };
                let valid_value = match key {
                    "ansible_connection" => matches!(value, "ssh" | "local"),
                    "ansible_port" => value.parse::<u16>().is_ok_and(|port| port > 0),
                    "ansible_host" => {
                        !value.is_empty()
                            && value.len() <= 255
                            && value
                                .bytes()
                                .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
                    }
                    "ansible_user" => {
                        !value.is_empty()
                            && value.len() <= 128
                            && value
                                .bytes()
                                .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
                    }
                    _ => false,
                };
                if key.is_empty()
                    || value.is_empty()
                    || !key
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_".contains(&byte))
                    || !valid_value
                {
                    return Err(AdapterError::new(
                        "invalid_input",
                        "Ansible inventory host variables are limited to ansible_host, ansible_port, ansible_user and ssh/local ansible_connection",
                        false,
                    ));
                }
                if variables.insert(key.to_owned(), value.to_owned()).is_some() {
                    return Err(AdapterError::new(
                        "ansible_target_ambiguous",
                        "Ansible inventory declares a host variable more than once",
                        false,
                    ));
                }
            }
            if hosts.insert(alias.to_owned(), variables).is_some() {
                return Err(AdapterError::new(
                    "ansible_target_ambiguous",
                    "Ansible inventory declares a host more than once; use a unique alias per Resource",
                    false,
                ));
            }
        }
        let Some(host_variables) = hosts.get(host) else {
            return Err(AdapterError::new(
                "ansible_target_ambiguous",
                "Ansible limit must identify one host explicitly declared in the static inventory",
                false,
            ));
        };
        let expected_address = target
            .get("management_address")
            .and_then(Value::as_str)
            .filter(|address| !address.is_empty())
            .map(|address| {
                address.parse::<IpAddr>().map_err(|_| {
                    AdapterError::new(
                        "ansible_target_mismatch",
                        "Resource management_address must be a valid IP address",
                        false,
                    )
                })
            })
            .transpose()?;
        if host_variables
            .get("ansible_connection")
            .is_none_or(|connection| connection == "ssh")
            && expected_address.is_none()
        {
            return Err(AdapterError::new(
                "ansible_target_mismatch",
                "SSH inventory hosts require a Resource-authorized management_address",
                false,
            ));
        }
        if let Some(expected_address) = expected_address {
            let inventory_address = host_variables
                .get("ansible_host")
                .map(String::as_str)
                .unwrap_or(host);
            if inventory_address.parse::<IpAddr>().ok() != Some(expected_address) {
                return Err(AdapterError::new(
                    "ansible_target_mismatch",
                    "The selected inventory host address does not match the Resource's authorized management_address",
                    false,
                ));
            }
            let matching_aliases = hosts
                .iter()
                .filter_map(|(alias, variables)| {
                    let address = variables
                        .get("ansible_host")
                        .map(String::as_str)
                        .unwrap_or(alias.as_str());
                    (address.parse::<IpAddr>().ok() == Some(expected_address))
                        .then_some(alias.as_str())
                })
                .collect::<Vec<_>>();
            if matching_aliases.len() != 1 || matching_aliases[0] != host {
                return Err(AdapterError::new(
                    "ansible_target_ambiguous",
                    "The Resource management_address resolves to more than one Ansible inventory host",
                    false,
                ));
            }
        }
        Ok((inventory, host.to_owned()))
    }

    fn validate_request_identity(request: &AdapterRequest) -> Result<(), AdapterError> {
        for (field, expected) in [
            ("tenant_id", request.tenant_id),
            ("resource_id", request.resource_id),
        ] {
            if request
                .target
                .get(field)
                .is_none_or(|value| value != &json!(expected))
            {
                return Err(AdapterError::new(
                    "ansible_target_mismatch",
                    format!("Ansible {field} must match the authenticated Adapter request"),
                    false,
                ));
            }
        }
        Ok(())
    }

    async fn run_readonly_command(
        &self,
        inventory: &Path,
        host: &str,
        arguments: &[&str],
        credential: Option<&crate::vault::SecretValue>,
    ) -> Result<String, AdapterError> {
        let command_text = arguments.join(" ");
        let root = std::env::temp_dir().join(format!("marron-ansible-read-{}", Uuid::new_v4()));
        std::fs::create_dir(&root).map_err(|_| {
            AdapterError::new(
                "ansible_state_unavailable",
                "could not create the Ansible result directory",
                false,
            )
        })?;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).map_err(|_| {
            AdapterError::new(
                "ansible_state_unavailable",
                "could not protect the Ansible result directory",
                false,
            )
        })?;
        let _cleanup = TemporaryDirectory(root.clone());
        let home = root.join("home");
        let tree = root.join("tree");
        for directory in [&home, &tree] {
            std::fs::create_dir(directory).map_err(|_| {
                AdapterError::new(
                    "ansible_state_unavailable",
                    "could not prepare a private Ansible working directory",
                    false,
                )
            })?;
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700)).map_err(
                |_| {
                    AdapterError::new(
                        "ansible_state_unavailable",
                        "could not protect a private Ansible working directory",
                        false,
                    )
                },
            )?;
        }
        let inventory_arg = inventory.to_str().ok_or_else(|| {
            AdapterError::new("invalid_input", "inventory path is not valid UTF-8", false)
        })?;
        let tree_arg = tree.to_str().ok_or_else(|| {
            AdapterError::new(
                "ansible_state_unavailable",
                "Ansible result path is not valid UTF-8",
                false,
            )
        })?;
        // Discovery credentials may contain arbitrary Ansible extra vars.
        // Preview forwards only connection identity and authentication; it
        // cannot override the connection, module, plugin, or probe command.
        let credential_file = if let Some(credential) = credential {
            let Some(values) = credential.expose().as_object() else {
                return Err(AdapterError::new(
                    "invalid_credential",
                    "Ansible credentials must be an object",
                    false,
                ));
            };
            let mut allowed = serde_json::Map::new();
            for key in ["ansible_user", "ansible_password", "ansible_ssh_pass"] {
                if let Some(value) = values.get(key) {
                    let Some(text) = value.as_str() else {
                        return Err(AdapterError::new(
                            "invalid_credential",
                            format!("Ansible read-only credential field '{key}' must be a string"),
                            false,
                        ));
                    };
                    if text.is_empty() || text.len() > 4096 {
                        return Err(AdapterError::new(
                            "invalid_credential",
                            format!(
                                "Ansible read-only credential field '{key}' has an invalid length"
                            ),
                            false,
                        ));
                    }
                    if key == "ansible_user"
                        && !text
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
                    {
                        return Err(AdapterError::new(
                            "invalid_credential",
                            "Ansible read-only ansible_user contains unsupported characters",
                            false,
                        ));
                    }
                    allowed.insert(key.to_owned(), value.clone());
                }
            }
            if allowed.is_empty() {
                None
            } else {
                Some(create_credential_file_payload(&Value::Object(allowed))?)
            }
        } else {
            None
        };
        let credential_argument = credential_file
            .as_ref()
            .map(|file| format!("@{}", file.path().display()));
        let mut command_arguments = vec![
            host,
            "--inventory",
            inventory_arg,
            "--module-name",
            "command",
            "--args",
            &command_text,
            "--limit",
            host,
            "--ssh-common-args",
            "-F /dev/null",
            "--tree",
            tree_arg,
        ];
        if let Some(extra_vars) = credential_argument.as_deref() {
            command_arguments.extend(["--extra-vars", extra_vars]);
        }
        // Avoid inherited ANSIBLE_* settings and user SSH ProxyCommand hooks.
        // A private temporary HOME prevents custom per-user Ansible plugins
        // from being loaded; only the original trusted known_hosts is copied.
        if let Some(user_home) = std::env::var_os("HOME") {
            let known_hosts = PathBuf::from(user_home).join(".ssh/known_hosts");
            if known_hosts.is_file() {
                let ssh_dir = home.join(".ssh");
                std::fs::create_dir(&ssh_dir).map_err(|_| {
                    AdapterError::new(
                        "ansible_state_unavailable",
                        "could not prepare trusted SSH host keys",
                        false,
                    )
                })?;
                std::fs::set_permissions(&ssh_dir, std::fs::Permissions::from_mode(0o700))
                    .map_err(|_| {
                        AdapterError::new(
                            "ansible_state_unavailable",
                            "could not protect trusted SSH host keys",
                            false,
                        )
                    })?;
                let destination = ssh_dir.join("known_hosts");
                std::fs::copy(known_hosts, &destination).map_err(|_| {
                    AdapterError::new(
                        "ansible_state_unavailable",
                        "could not copy trusted SSH host keys",
                        false,
                    )
                })?;
                std::fs::set_permissions(&destination, std::fs::Permissions::from_mode(0o600))
                    .map_err(|_| {
                        AdapterError::new(
                            "ansible_state_unavailable",
                            "could not protect trusted SSH host keys",
                            false,
                        )
                    })?;
            }
        }
        let mut command = Command::new(self.ansible_binary());
        command
            .kill_on_drop(true)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &home)
            .env("TMPDIR", &root)
            .env("LANG", "C.UTF-8")
            .env("ANSIBLE_CONFIG", "/dev/null")
            .env("ANSIBLE_INVENTORY_ENABLED", "ini")
            .env("ANSIBLE_HOST_KEY_CHECKING", "True")
            .env("ANSIBLE_NOCOLOR", "1")
            .env("ANSIBLE_LOCAL_TEMP", &root)
            .args(&command_arguments)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(auth_sock) = std::env::var_os("SSH_AUTH_SOCK") {
            command.env("SSH_AUTH_SOCK", auth_sock);
        }
        let output = timeout(Duration::from_secs(30), command.output())
            .await
            .map_err(|_| AdapterError::new("timeout", "read-only Ansible probe timed out", true))?
            .map_err(|_| {
                AdapterError::new(
                    "ansible_state_unavailable",
                    "Ansible could not start the read-only state probe",
                    true,
                )
            })?;
        if output.stdout.len() > MAX_COMMAND_OUTPUT || output.stderr.len() > MAX_COMMAND_OUTPUT {
            return Err(AdapterError::new(
                "output_too_large",
                "Ansible state probe output exceeded the limit",
                false,
            ));
        }
        if !output.status.success() {
            let mut message = String::from_utf8_lossy(&output.stderr)
                .chars()
                .take(512)
                .collect::<String>();
            if let Some(credential) = credential {
                credential.redact_string(&mut message);
            }
            return Err(AdapterError::new(
                "ansible_state_unavailable",
                if message.trim().is_empty() {
                    "read-only Ansible state probe failed".to_owned()
                } else {
                    message
                },
                true,
            ));
        }
        let entries = std::fs::read_dir(&tree).map_err(|_| {
            AdapterError::new(
                "ansible_state_unavailable",
                "Ansible did not write a host result",
                true,
            )
        })?;
        let files = entries
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .collect::<Vec<_>>();
        if files.len() != 1 || files[0].file_name().and_then(|name| name.to_str()) != Some(host) {
            return Err(AdapterError::new(
                "ansible_target_ambiguous",
                "Ansible did not return exactly one result for the selected host",
                false,
            ));
        }
        let payload: Value = serde_json::from_slice(&std::fs::read(&files[0]).map_err(|_| {
            AdapterError::new(
                "ansible_state_unavailable",
                "could not read Ansible host result",
                true,
            )
        })?)
        .map_err(|_| {
            AdapterError::new(
                "invalid_adapter_output",
                "Ansible returned invalid host JSON",
                false,
            )
        })?;
        if payload.get("failed").and_then(Value::as_bool) == Some(true)
            || payload.get("unreachable").and_then(Value::as_bool) == Some(true)
        {
            return Err(AdapterError::new(
                "ansible_state_unavailable",
                format!("read-only command failed on the selected host: {command_text}"),
                true,
            ));
        }
        let mut stdout = payload
            .get("stdout")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| {
                AdapterError::new(
                    "invalid_adapter_output",
                    "Ansible result did not include stdout",
                    false,
                )
            })?;
        if let Some(credential) = credential {
            credential.redact_string(&mut stdout);
        }
        Ok(stdout)
    }

    async fn collect_host_state(
        &self,
        request: &AdapterRequest,
        credential: Option<&crate::vault::SecretValue>,
    ) -> Result<Value, AdapterError> {
        Self::validate_request_identity(request)?;
        let (inventory, host) = self.validated_host(&request.target)?;
        let links = self
            .run_readonly_command(
                &inventory,
                &host,
                &["ip", "-j", "-d", "link", "show"],
                credential,
            )
            .await?;
        let addresses = self
            .run_readonly_command(
                &inventory,
                &host,
                &["ip", "-j", "address", "show"],
                credential,
            )
            .await?;
        let routes = self
            .run_readonly_command(
                &inventory,
                &host,
                &["ip", "-j", "route", "show", "table", "all"],
                credential,
            )
            .await?;
        let bridge_vlans = self
            .run_readonly_command(
                &inventory,
                &host,
                &["bridge", "-j", "vlan", "show"],
                credential,
            )
            .await?;
        let parse = |text: String, field: &str| {
            serde_json::from_str::<Value>(&text).map_err(|_| {
                AdapterError::new(
                    "invalid_adapter_output",
                    format!("remote {field} command returned invalid JSON"),
                    false,
                )
            })
        };
        let mut state = normalize_linux_state(json!({
            "interfaces": parse(links, "interface")?,
            "addresses": parse(addresses, "address")?,
            "routes": parse(routes, "route")?,
            "bridge_vlans": parse(bridge_vlans, "bridge VLAN")?,
        }));
        if let Some(credential) = credential {
            credential.redact(&mut state);
        }
        Ok(state)
    }

    async fn run_playbook(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        Self::validate_request_identity(request)?;
        let playbook = self.validated_file(&request.target, "playbook")?;
        let (inventory, limit) = self.validated_host(&request.target)?;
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
            .arg(&limit)
            .arg("--timeout")
            .arg("10");
        let extra_vars_path = create_credential_file(request.credential.as_ref())?;
        if let Some(path) = extra_vars_path.as_ref() {
            command
                .arg("--extra-vars")
                .arg(format!("@{}", path.path().display()));
        }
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
            "mode": "apply",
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
        // Process presence is not itself an operation capability. In
        // particular, arbitrary Ansible Playbooks have no trustworthy
        // side-effect-free Plan, so no config.validate / config.apply is
        // exposed at process scope.
        CapabilitySet::default()
    }

    async fn get_capabilities_for(&self, request: &AdapterRequest) -> CapabilitySet {
        let mut capabilities = self.get_capabilities().await;
        let executables_available = self.allowed_root.as_ref().is_some_and(|root| root.is_dir())
            && run_command(
                &self.ansible_binary(),
                &["--version"],
                Duration::from_secs(5),
            )
            .await
            .is_ok();
        // A Resource identity is part of the immutable authorization target;
        // callers cannot spoof it by passing a different target object.
        if executables_available
            && Self::validate_request_identity(request).is_ok()
            && self.validated_host(&request.target).is_ok()
        {
            capabilities.0.insert("state.read".into());
            capabilities.0.insert("discovery.interfaces".into());
            capabilities.0.insert("discovery.addresses".into());
            capabilities.0.insert("discovery.routes".into());
            capabilities.0.insert("config.verify".into());
        } else {
            capabilities.0.remove("config.validate");
            capabilities.0.remove("config.apply");
            capabilities.0.remove("config.verify");
        }
        capabilities
    }

    async fn discover(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        let state = self
            .collect_host_state(request, request.credential.as_ref())
            .await?;
        Ok(AdapterResult {
            data: state,
            metadata: json!({
                "adapter": self.id(),
                "protocol": "ansible",
                "read_only": true
            }),
        })
    }

    async fn get_state(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        self.discover(request).await
    }

    async fn plan(&self, _request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        // An arbitrary Ansible Playbook is executable code. Check Mode is not
        // a side-effect boundary, while a read-only state comparison is not a
        // truthful preview of the changes the Playbook would make. Refuse to
        // manufacture a successful Plan; without config.validate, Operations
        // cannot pass this Adapter through Preview into Apply.
        Err(AdapterError::new(
            "ansible_preview_unavailable",
            "Preview is unavailable for arbitrary Ansible Playbooks. Marron does not run Check Mode or execute Playbook tasks during Preview; use a declarative Adapter with a truthful read-only Plan before applying changes.",
            false,
        ))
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
        self.run_playbook(request).await
    }

    async fn verify(&self, request: &AdapterRequest) -> Result<AdapterResult, AdapterError> {
        let observed = self
            .collect_host_state(request, request.credential.as_ref())
            .await?;
        let data = verify_linux_desired_state(&request.target, &observed, request.resource_id)?;
        let matches = data
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(AdapterResult {
            data,
            metadata: json!({"adapter": self.id(), "verified": matches}),
        })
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
    let mut ordered = secrets
        .iter()
        .filter(|secret| !secret.is_empty())
        .collect::<Vec<_>>();
    ordered.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    let mut sanitized = String::with_capacity(output.len());
    let mut offset = 0;
    while offset < output.len() {
        let remainder = &output[offset..];
        if let Some(secret) = ordered
            .iter()
            .find(|secret| remainder.starts_with(secret.as_str()))
        {
            sanitized.push_str("[REDACTED]");
            offset += secret.len();
        } else {
            let character = remainder
                .chars()
                .next()
                .expect("offset is always a UTF-8 character boundary");
            sanitized.push(character);
            offset += character.len_utf8();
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
        LinuxNativeAdapter, address_record_matches, bridge_vlan_membership_state,
        normalize_linux_state, normalize_linux_state_for_mtu_target,
        supports_device_agent_rollback_action, valid_interface_name,
        validate_static_address_record, verify_linux_desired_state,
    };
    use serde_json::{Value, json};
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};
    use tokio::process::Command;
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
    fn projects_canonical_network_mtu_only_from_one_authorized_named_interface() {
        let raw = json!({"interfaces":[
            {"ifname":"eth0","ifindex":2,"mtu":9000},
            {"ifname":"br0","ifindex":3,"mtu":1500}
        ]});
        let selected = normalize_linux_state_for_mtu_target(raw.clone(), Some("br0"));
        assert_eq!(selected.pointer("/network/mtu"), Some(&json!(1500)));
        assert_eq!(selected.pointer("/interfaces/1/mtu"), Some(&json!(1500)));

        let unselected = normalize_linux_state_for_mtu_target(raw.clone(), None);
        assert!(unselected.pointer("/network/mtu").is_none());
        let missing = normalize_linux_state_for_mtu_target(raw.clone(), Some("eno9"));
        assert!(missing.pointer("/network/mtu").is_none());

        let duplicate = normalize_linux_state_for_mtu_target(
            json!({"interfaces":[
                {"ifname":"eth0","ifindex":2,"mtu":9000},
                {"ifname":"eth0","ifindex":3,"mtu":1500}
            ]}),
            Some("eth0"),
        );
        assert!(duplicate.pointer("/network/mtu").is_none());

        let malformed = normalize_linux_state_for_mtu_target(
            json!({"interfaces":[{"ifname":"eth0","ifindex":2,"mtu":"9000"}]}),
            Some("eth0"),
        );
        assert!(malformed.pointer("/network/mtu").is_none());
    }

    #[test]
    fn device_agent_rollback_capability_matches_the_implemented_restore_scope() {
        assert!(supports_device_agent_rollback_action(Some("set_mtu")));
        assert!(supports_device_agent_rollback_action(Some(
            "set_link_state"
        )));
        assert!(supports_device_agent_rollback_action(Some(
            "set_bridge_vlan_filtering"
        )));
        assert!(supports_device_agent_rollback_action(Some(
            "set_bridge_vlan_membership"
        )));
        assert!(supports_device_agent_rollback_action(Some("add_address")));
        assert!(supports_device_agent_rollback_action(Some(
            "remove_address"
        )));
        for action in [
            "set_address",
            "add_bridge_vlan",
            "remove_bridge_vlan",
            "unsupported",
        ] {
            assert!(
                !supports_device_agent_rollback_action(Some(action)),
                "{action} must not advertise config.rollback while its restore path is unsupported"
            );
        }
        assert!(!supports_device_agent_rollback_action(None));

        let backup = json!({
            "adapter":"linux-native",
            "resource_id":"00000000-0000-0000-0000-000000000001",
            "state":{"interfaces":[
                {"ifname":"eth0","mtu":1500,"flags":["UP"]},
                {"ifname":"br0","linkinfo":{"info_kind":"bridge","info_data":{"vlan_filtering":0}}}
            ],"addresses":[
                {"ifname":"eth0","addr_info":[{"local":"192.0.2.8","prefixlen":24,"scope":"global","label":"eth0:1","protocol":"static","valid_life_time":"forever","preferred_life_time":"forever"}]}
            ]}
        });
        let mtu = LinuxNativeAdapter::rollback_agent_intent(
            &json!({"action":"set_mtu","interface":"eth0"}),
            &backup,
        )
        .expect("MTU restoration intent is supported");
        assert_eq!(
            mtu,
            json!({"action":"set_mtu","interface":"eth0","mtu":1500})
        );
        let link_state = LinuxNativeAdapter::rollback_agent_intent(
            &json!({"action":"set_link_state","interface":"eth0"}),
            &backup,
        )
        .expect("link-state restoration intent is supported");
        assert_eq!(
            link_state,
            json!({"action":"set_link_state","interface":"eth0","state":"up"})
        );
        let vlan_filtering = LinuxNativeAdapter::rollback_agent_intent(
            &json!({"action":"set_bridge_vlan_filtering","interface":"br0","enabled":true}),
            &backup,
        )
        .expect("Bridge VLAN filtering restoration intent is supported");
        assert_eq!(
            vlan_filtering,
            json!({"action":"set_bridge_vlan_filtering","interface":"br0","enabled":false})
        );
        let membership_backup = json!({
            "state": {
                "interfaces": [
                    {"ifname":"br0","linkinfo":{"info_kind":"bridge","info_data":{"vlan_filtering":1}}},
                    {"ifname":"eth0","master":"br0"}
                ],
                "bridge_vlans": [{"ifname":"eth0","vlans":[
                    {"vlan":20,"flags":["PVID","Egress Untagged"]},
                    {"vlan":200}
                ]}]
            }
        });
        let pvid = LinuxNativeAdapter::rollback_agent_intent(
            &json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":true,"pvid":false}),
            &membership_backup,
        )
        .expect("membership Rollback restores the previous PVID and untagged flags");
        assert_eq!(
            pvid,
            json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":false,"pvid":true})
        );
        let previous_pvid_backup = json!({
            "state": {
                "interfaces": [
                    {"ifname":"br0","linkinfo":{"info_kind":"bridge","info_data":{"vlan_filtering":1}}},
                    {"ifname":"eth0","master":"br0"}
                ],
                "bridge_vlans": [{"ifname":"eth0","vlans":[
                    {"vlan":1,"flags":["PVID","Egress Untagged"]},
                    {"vlan":20},
                    {"vlan":200}
                ]}]
            }
        });
        let restore_previous_pvid = LinuxNativeAdapter::rollback_agent_intent(
            &json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":false,"pvid":true}),
            &previous_pvid_backup,
        )
        .expect("membership Rollback captures a different prior PVID");
        assert_eq!(
            restore_previous_pvid,
            json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":true,"pvid":false,"previous_pvid_vlan_id":1})
        );
        let previously_absent = LinuxNativeAdapter::rollback_agent_intent(
            &json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":300,"present":true,"tagged":true,"pvid":false}),
            &membership_backup,
        )
        .expect("membership Rollback removes a VLAN that was absent before Apply");
        assert_eq!(
            previously_absent,
            json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":300,"present":false,"tagged":true,"pvid":false,"previous_pvid_vlan_id":20})
        );
        let add_rollback = LinuxNativeAdapter::rollback_agent_intent(
            &json!({"action":"add_address","interface":"eth0","address":"198.51.100.8/24","scope":"global"}),
            &backup,
        )
        .expect("Add Rollback removes only an address absent from its backup");
        assert_eq!(
            add_rollback,
            json!({"action":"remove_address","interface":"eth0","address":"198.51.100.8/24"})
        );
        let remove_rollback = LinuxNativeAdapter::rollback_agent_intent(
            &json!({"action":"remove_address","interface":"eth0","address":"192.0.2.8/24"}),
            &backup,
        )
        .expect("Remove Rollback restores the exact approved backup address");
        assert_eq!(
            remove_rollback,
            json!({"action":"add_address","interface":"eth0","address":"192.0.2.8/24","scope":"global","label":"eth0:1"})
        );
        let unsupported = LinuxNativeAdapter::rollback_agent_intent(
            &json!({"action":"remove_address","interface":"eth0","address":"203.0.113.8/24"}),
            &backup,
        )
        .expect_err("Rollback refuses to invent a missing pre-Apply address");
        assert_eq!(unsupported.code, "invalid_backup");
    }

    #[tokio::test]
    async fn linux_interface_address_operations_use_exact_add_and_delete_argv() {
        let adapter = LinuxNativeAdapter::new("ip", "bridge");
        let request = |target| AdapterRequest {
            tenant_id: Uuid::new_v4(),
            resource_id: Uuid::new_v4(),
            requested_capabilities: CapabilitySet::default(),
            protocols: vec![],
            target,
            credential: None,
        };
        let add = adapter
            .validated_operation(&request(json!({
                "action":"add_address","interface":"eth0","address":"192.0.2.10/24","scope":"global","label":"eth0:1"
            })))
            .await
            .unwrap();
        assert_eq!(
            add,
            [
                "ip",
                "address",
                "add",
                "192.0.2.10/24",
                "dev",
                "eth0",
                "scope",
                "global",
                "label",
                "eth0:1"
            ]
        );
        let remove = adapter
            .validated_operation(&request(json!({
                "action":"remove_address","interface":"eth0","address":"2001:db8::10/64"
            })))
            .await
            .unwrap();
        assert_eq!(
            remove,
            ["ip", "address", "del", "2001:db8::10/64", "dev", "eth0"]
        );
        let legacy_replace = adapter
            .validated_operation(&request(json!({
                "action":"set_address","interface":"eth0","address":"192.0.2.10/24"
            })))
            .await
            .expect_err("the legacy replace action must not bypass IPAM Reconciliation");
        assert_eq!(legacy_replace.code, "unsupported_configuration");
        for invalid in [
            "192.0.2.0/24",
            "192.0.2.255/24",
            "127.0.0.1/8",
            "224.0.0.1/24",
            "::1/128",
            "ff02::1/64",
        ] {
            let error = adapter
                .validated_operation(&request(json!({
                    "action":"add_address","interface":"eth0","address":invalid,"scope":"global"
                })))
                .await
                .unwrap_err();
            assert_eq!(error.code, "unsupported_address_scope", "{invalid}");
        }
    }

    #[test]
    fn address_identity_and_dynamic_flags_are_checked_semantically() {
        let expected = "2001:db8::10/64";
        let record = json!({"local":"2001:0db8:0:0:0:0:0:10","prefixlen":64});
        assert!(address_record_matches(&record, expected));
        assert!(!address_record_matches(&record, "2001:db8::10/128"));
        assert!(!address_record_matches(&record, "192.0.2.10/64"));

        let stable = json!({"local":"192.0.2.10","prefixlen":24,"scope":"global","protocol":"static","valid_life_time":"forever","preferred_life_time":"forever"});
        assert!(validate_static_address_record(&stable).is_ok());
        let dhcp = json!({"local":"192.0.2.10","prefixlen":24,"protocol":"dhcp"});
        assert_eq!(
            validate_static_address_record(&dhcp).unwrap_err().code,
            "dynamic_address_protected"
        );
        let temporary = json!({"local":"2001:db8::10","prefixlen":64,"flags":["temporary"]});
        assert_eq!(
            validate_static_address_record(&temporary).unwrap_err().code,
            "transient_address_protected"
        );
        let finite =
            json!({"local":"192.0.2.10","prefixlen":24,"scope":"global","valid_life_time":300});
        assert_eq!(
            validate_static_address_record(&finite).unwrap_err().code,
            "finite_lifetime_address_protected"
        );
    }

    #[test]
    fn bridge_vlan_membership_state_parses_flags_and_rejects_ambiguous_backups() {
        let snapshot = json!([
            {"ifname":"eth0","vlans":[
                {"vlan":20,"flags":["PVID","Egress Untagged"]},
                {"vlan":200}
            ]}
        ]);
        assert_eq!(
            bridge_vlan_membership_state(&snapshot, "eth0", 20).unwrap(),
            Some(super::BridgeVlanMembershipState {
                tagged: false,
                pvid: true
            })
        );
        assert_eq!(
            bridge_vlan_membership_state(&snapshot, "eth0", 200).unwrap(),
            Some(super::BridgeVlanMembershipState {
                tagged: true,
                pvid: false
            })
        );
        assert_eq!(
            bridge_vlan_membership_state(&snapshot, "eth0", 300).unwrap(),
            None
        );
        assert!(
            bridge_vlan_membership_state(
                &json!([
                    {"ifname":"eth0","vlans":[]},
                    {"ifname":"eth0","vlans":[]}
                ]),
                "eth0",
                20
            )
            .is_err()
        );
    }

    #[test]
    fn verifies_bridge_vlan_tagging_and_pvid_as_a_single_membership_state() {
        let observed = normalize_linux_state(json!({
            "interfaces":[
                {"ifname":"br0","ifindex":2,"linkinfo":{"info_kind":"bridge","info_data":{"vlan_filtering":1}}},
                {"ifname":"eth0","ifindex":3,"master":"br0"}
            ],
            "bridge_vlans":[{"ifname":"eth0","vlans":[
                {"vlan":20,"flags":["PVID","Egress Untagged"]},
                {"vlan":200}
            ]}]
        }));
        let pvid = verify_linux_desired_state(
            &json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":false,"pvid":true}),
            &observed,
            Uuid::new_v4(),
        )
        .unwrap();
        assert_eq!(pvid["success"], true);
        let wrong_flags = verify_linux_desired_state(
            &json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":true,"pvid":false}),
            &observed,
            Uuid::new_v4(),
        )
        .unwrap();
        assert_eq!(wrong_flags["success"], false);
        let absent = verify_linux_desired_state(
            &json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":300,"present":false,"tagged":true,"pvid":false}),
            &observed,
            Uuid::new_v4(),
        )
        .unwrap();
        assert_eq!(absent["success"], true);
        let wrong_bridge = verify_linux_desired_state(
            &json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br9","vlan_id":20,"present":true,"tagged":false,"pvid":true}),
            &observed,
            Uuid::new_v4(),
        )
        .unwrap();
        assert_eq!(wrong_bridge["success"], false);
        assert!(verify_linux_desired_state(
            &json!({"action":"set_bridge_vlan_membership","interface":"eth0","bridge_interface":"br0","vlan_id":20,"present":true,"tagged":true,"pvid":true}),
            &observed,
            Uuid::new_v4(),
        )
        .is_err());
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
        let request = AdapterRequest {
            tenant_id: Uuid::new_v4(),
            resource_id: Uuid::new_v4(),
            requested_capabilities: CapabilitySet::new(["config.apply"]),
            protocols: Vec::new(),
            target: json!({"action":"set_mtu","interface":"eth0","mtu":1500}),
            credential: None,
        };
        let adapter = LinuxNativeAdapter::default()
            .bind_to_current_namespace(request.tenant_id, request.resource_id)
            .unwrap();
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
  "-6 -j route show table all") printf '%s' '[]' ;;
  *) exit 2 ;;
esac
"##,
        );
        executable(
            &bridge,
            "#!/bin/sh\nprintf '%s' '[{\"ifname\":\"br0\",\"vlans\":[{\"vlan\":100}]}]'\n",
        );
        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let adapter = LinuxNativeAdapter::new(&ip, &bridge)
            .bind_to_current_namespace(tenant_id, resource_id)
            .unwrap();
        let request = AdapterRequest {
            tenant_id,
            resource_id,
            requested_capabilities: CapabilitySet::default(),
            protocols: vec!["iproute2".into()],
            target: json!({"tenant_id":tenant_id,"resource_id":resource_id}),
            credential: None,
        };
        let capabilities = adapter.get_capabilities_for(&request).await;
        assert!(capabilities.contains_all([
            "discovery.interfaces",
            "discovery.addresses",
            "discovery.routes",
            "discovery.vlans",
            "state.read",
        ]));
        let request = AdapterRequest {
            requested_capabilities: capabilities,
            ..request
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
  "-6 -j route show table all") printf '%s' '[]' ;;
  *) exit 2 ;;
esac
"##,
            log.display()
        );
        executable(&ip, &script);
        executable(&bridge, "#!/bin/sh\nprintf '%s' '[]'\n");
        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let mut adapter = LinuxNativeAdapter::new(&ip, &bridge)
            .bind_to_current_namespace(tenant_id, resource_id)
            .unwrap();
        adapter.enable_isolated_test_changes();
        let request = AdapterRequest {
            tenant_id,
            resource_id,
            requested_capabilities: CapabilitySet::new(["config.apply"]),
            protocols: Vec::new(),
            target: json!({"tenant_id":tenant_id,"resource_id":resource_id,"action":"set_mtu","interface":"br0","mtu":9000}),
            credential: None,
        };
        let capabilities = adapter.get_capabilities_for(&request).await;
        assert!(capabilities.contains("config.apply"));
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
    async fn linux_binding_rejects_resource_and_target_spoofing_before_commands() {
        let root = test_directory("linux-binding");
        let ip = root.join("ip");
        let bridge = root.join("bridge");
        let calls = root.join("calls.log");
        executable(
            &ip,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nprintf '%s' '[]'\n",
                calls.display()
            ),
        );
        executable(&bridge, "#!/bin/sh\nprintf '%s' '[]'\n");
        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let adapter = LinuxNativeAdapter::new(&ip, &bridge)
            .bind_to_current_namespace(tenant_id, resource_id)
            .unwrap();
        let request = AdapterRequest {
            tenant_id,
            resource_id: Uuid::new_v4(),
            requested_capabilities: CapabilitySet::new(["config.apply"]),
            protocols: Vec::new(),
            target: json!({"resource_id":resource_id}),
            credential: None,
        };
        assert_eq!(
            adapter.discover(&request).await.unwrap_err().code,
            "resource_binding_mismatch"
        );
        assert!(adapter.get_capabilities_for(&request).await.0.is_empty());

        let spoofed = AdapterRequest {
            resource_id,
            target: json!({"tenant_id":Uuid::new_v4(),"resource_id":resource_id}),
            ..request
        };
        assert_eq!(
            adapter.plan(&spoofed).await.unwrap_err().code,
            "resource_binding_mismatch"
        );
        assert_eq!(
            adapter
                .apply(
                    &spoofed,
                    ApplyAuthorization {
                        approved: true,
                        change_allowed: true
                    }
                )
                .await
                .unwrap_err()
                .code,
            "resource_binding_mismatch"
        );
        assert!(
            !calls.exists(),
            "no iproute2 command may run for a mismatched target"
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn linux_binding_stops_when_namespace_identity_changes_or_disappears() {
        let root = test_directory("linux-netns-binding");
        let ip = root.join("ip");
        let bridge = root.join("bridge");
        let calls = root.join("calls.log");
        executable(
            &ip,
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nprintf '%s' '[]'\n",
                calls.display()
            ),
        );
        executable(&bridge, "#!/bin/sh\nprintf '%s' '[]'\n");
        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let mut adapter = LinuxNativeAdapter::new(&ip, &bridge)
            .bind_to_current_namespace(tenant_id, resource_id)
            .unwrap();
        let request = AdapterRequest {
            tenant_id,
            resource_id,
            requested_capabilities: CapabilitySet::new(["state.read"]),
            protocols: Vec::new(),
            target: json!({"tenant_id":tenant_id,"resource_id":resource_id}),
            credential: None,
        };

        let fake_namespace = root.join("netns");
        std::os::unix::fs::symlink("/proc/self/ns/mnt", &fake_namespace).unwrap();
        adapter.namespace_path = fake_namespace.clone();
        assert_eq!(
            adapter.get_state(&request).await.unwrap_err().code,
            "network_namespace_mismatch"
        );
        assert_eq!(
            adapter.backup_config(&request).await.unwrap_err().code,
            "network_namespace_mismatch"
        );
        assert_eq!(
            adapter
                .rollback(
                    &request,
                    &json!({}),
                    ApplyAuthorization {
                        approved: true,
                        change_allowed: true
                    }
                )
                .await
                .unwrap_err()
                .code,
            "network_namespace_mismatch"
        );
        assert!(adapter.get_capabilities_for(&request).await.0.is_empty());
        assert!(!calls.exists());

        fs::remove_file(&fake_namespace).unwrap();
        assert_eq!(
            adapter.discover(&request).await.unwrap_err().code,
            "network_namespace_unavailable"
        );
        assert!(!calls.exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    #[ignore = "requires an explicitly isolated CAP_NET_ADMIN network namespace"]
    async fn linux_native_adapter_real_network_namespace_round_trip() {
        const INTERFACE: &str = "marron-e2e0";

        assert_eq!(
            std::env::var("MARRON_LINUX_NATIVE_NETNS_TEST").as_deref(),
            Ok("1"),
            "set MARRON_LINUX_NATIVE_NETNS_TEST=1 only inside the disposable network namespace"
        );
        let host_netns = std::env::var("MARRON_TEST_HOST_NETNS")
            .expect("the test launcher must provide the host network namespace identifier");
        assert_ne!(
            fs::read_link("/proc/self/ns/net")
                .unwrap()
                .to_string_lossy(),
            host_netns,
            "this test must run in a network namespace separate from the host"
        );
        assert!(
            super::network_admin_capability(),
            "the isolated test namespace must have CAP_NET_ADMIN"
        );

        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let adapter = LinuxNativeAdapter {
            test_unmanaged: true,
            ..LinuxNativeAdapter::default()
        }
        .bind_to_current_namespace(tenant_id, resource_id)
        .unwrap();
        // The disposable container has no host systemd service manager to
        // inspect. Isolation and CAP_NET_ADMIN are checked above; only the
        // network-manager probe is overridden for this namespace-only test.
        assert_eq!(
            adapter.manager_state().await,
            super::NetworkManagerState::Unmanaged,
            "the isolated test namespace must not have a configured network manager"
        );

        let create = Command::new("ip")
            .args(["link", "add", INTERFACE, "type", "dummy"])
            .output()
            .await
            .unwrap();
        assert!(
            create.status.success(),
            "could not create the disposable dummy interface: {}",
            String::from_utf8_lossy(&create.stderr)
        );
        let setup = Command::new("ip")
            .args(["link", "set", "dev", INTERFACE, "up"])
            .output()
            .await
            .unwrap();
        assert!(
            setup.status.success(),
            "could not bring up the disposable dummy interface: {}",
            String::from_utf8_lossy(&setup.stderr)
        );

        let request = AdapterRequest {
            tenant_id,
            resource_id,
            requested_capabilities: CapabilitySet::new([
                "state.read",
                "config.backup",
                "config.validate",
                "config.verify",
                "config.apply",
                "config.rollback",
            ]),
            protocols: vec!["iproute2".into()],
            target: json!({"tenant_id":tenant_id,"resource_id":resource_id,"action":"set_mtu","interface":INTERFACE,"mtu":9000}),
            credential: None,
        };

        let capabilities = adapter.get_capabilities_for(&request).await;
        assert!(
            capabilities.contains_all([
                "state.read",
                "config.backup",
                "config.validate",
                "config.verify",
                "config.apply",
                "config.rollback",
            ]),
            "unexpected Linux Native capabilities in the isolated namespace: {:?}",
            capabilities.0
        );

        let discovered = adapter.discover(&request).await.unwrap();
        let original = discovered.data["interfaces"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["name"] == INTERFACE)
            .expect("discovery should find the dummy interface");
        assert_eq!(original["mtu"], 1500);

        let preview = adapter.plan(&request).await.unwrap();
        assert_eq!(
            preview.data["command_preview"],
            json!(["ip", "link", "set", "dev", INTERFACE, "mtu", "9000"])
        );

        let backup = adapter.backup_config(&request).await.unwrap();
        assert!(
            backup
                .data
                .pointer("/state/interfaces")
                .and_then(Value::as_array)
                .is_some(),
            "backup should contain the live interface state"
        );

        let denied = adapter
            .apply(&request, ApplyAuthorization::default())
            .await
            .unwrap_err();
        assert_eq!(denied.code, "permission_denied");

        let applied = adapter
            .apply(
                &request,
                ApplyAuthorization {
                    approved: true,
                    change_allowed: true,
                },
            )
            .await
            .unwrap();
        assert_eq!(applied.data["exit_code"], 0);
        assert_eq!(applied.metadata["changed"], true);

        let verified = adapter.verify(&request).await.unwrap();
        assert_eq!(verified.metadata["verified"], true);
        let changed = verified.data["observed_state"]["interfaces"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["name"] == INTERFACE)
            .expect("verification should find the dummy interface");
        assert_eq!(changed["mtu"], 9000);

        let rolled_back = adapter
            .rollback(
                &request,
                &backup.data,
                ApplyAuthorization {
                    approved: true,
                    change_allowed: true,
                },
            )
            .await
            .unwrap();
        assert_eq!(rolled_back.data["exit_code"], 0);

        let restored = adapter.verify(&request).await.unwrap();
        let restored_interface = restored.data["observed_state"]["interfaces"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["name"] == INTERFACE)
            .expect("post-rollback verification should find the dummy interface");
        assert_eq!(restored_interface["mtu"], 1500);
        assert!(
            restored_interface["flags"]
                .as_array()
                .unwrap()
                .iter()
                .any(|flag| flag == "UP")
        );

        let cleanup = Command::new("ip")
            .args(["link", "del", "dev", INTERFACE])
            .output()
            .await
            .unwrap();
        assert!(
            cleanup.status.success(),
            "could not remove the disposable dummy interface: {}",
            String::from_utf8_lossy(&cleanup.stderr)
        );
    }

    #[tokio::test]
    async fn ansible_runner_preview_is_unavailable_without_running_any_tasks() {
        let root = test_directory("ansible-runner");
        let binary = root.join("ansible-playbook");
        let playbook_marker = root.join("playbook-was-executed");
        executable(
            &binary,
            &format!(
                "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo 'ansible-playbook [core 2.18]'; exit 0; fi\necho invoked > '{}'\nprintf '%s\\n' 'password=supersecret'\n",
                playbook_marker.display()
            ),
        );
        let ansible = root.join("ansible");
        let ansible_script = r##"#!/bin/sh
echo invoked > 'MARKER'
if [ "$1" = "--version" ]; then echo 'ansible [core 2.18]'; exit 0; fi
tree=''
command_text=''
while [ "$#" -gt 0 ]; do
  case "$1" in
    --tree) tree="$2"; shift 2 ;;
    --args) command_text="$2"; shift 2 ;;
    *) shift ;;
  esac
done
case "$command_text" in
  'ip -j -d link show') printf '%s' '{"changed":false,"stdout":"[{\"ifname\":\"eth0\",\"ifindex\":2,\"mtu\":1500,\"operstate\":\"UP\",\"flags\":[\"UP\"]}]"}' > "$tree/localhost" ;;
  'ip -j address show') printf '%s' '{"changed":false,"stdout":"[]"}' > "$tree/localhost" ;;
  'ip -j route show table all') printf '%s' '{"changed":false,"stdout":"[]"}' > "$tree/localhost" ;;
  'bridge -j vlan show') printf '%s' '{"changed":false,"stdout":"[]"}' > "$tree/localhost" ;;
  *) exit 1 ;;
esac
"##
        .replace(
            "MARKER",
            &root
                .join("read-only-probe-was-executed")
                .display()
                .to_string(),
        );
        executable(&ansible, &ansible_script);
        fs::write(
            root.join("site.yml"),
            format!(
                "- hosts: all\n  tasks:\n    - name: Deliberately side-effecting task for Preview regression coverage\n      ansible.builtin.shell: touch {}\n      check_mode: false\n",
                root.join("playbook-task-was-executed").display()
            ),
        )
        .unwrap();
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
        assert!(!capabilities.contains("config.apply"));
        assert!(
            !capabilities.contains("config.validate"),
            "Ansible must not advertise a Plan capability it cannot safely implement"
        );
        assert!(!capabilities.contains("config.verify"));
        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let request = AdapterRequest {
            tenant_id,
            resource_id,
            requested_capabilities: CapabilitySet::new(["config.validate"]),
            protocols: vec!["ansible".into()],
            target: json!({"tenant_id":tenant_id,"resource_id":resource_id,"playbook":"site.yml","inventory":"hosts.ini","limit":"localhost","action":"set_mtu","interface":"eth0","mtu":1500}),
            credential: Some(test_secret(
                tenant_id,
                json!({"ansible_password":"supersecret", "short_secret":"abc"}),
            )),
        };
        let result = runner.plan(&request).await.unwrap_err();
        assert_eq!(result.code, "ansible_preview_unavailable");
        assert!(result.message.contains("arbitrary Ansible Playbooks"));
        assert!(
            !playbook_marker.exists(),
            "Preview must not invoke ansible-playbook"
        );
        assert!(
            !root.join("read-only-probe-was-executed").exists(),
            "an unavailable Preview must not run state probes and masquerade as a successful Plan"
        );
        assert!(
            !root.join("playbook-task-was-executed").exists(),
            "Preview must not execute playbook tasks even when they opt out of Check Mode"
        );
        assert!(!super::redact_output("field=abc", &["abc".to_owned()]).contains("abc"));
        assert_eq!(
            runner
                .apply(&request, ApplyAuthorization::default())
                .await
                .unwrap_err()
                .code,
            "permission_denied"
        );
        assert!(
            !playbook_marker.exists(),
            "a denied Apply must not invoke the playbook"
        );
        assert!(
            !root.join("read-only-probe-was-executed").exists(),
            "an unavailable Preview must not run state probes"
        );
        assert!(
            !root.join("playbook-task-was-executed").exists(),
            "a denied Apply must not execute playbook tasks"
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

    #[tokio::test]
    async fn ansible_runner_reads_one_selected_host_and_verifies_observed_mtu() {
        let root = test_directory("ansible-state");
        let playbook = root.join("ansible-playbook");
        executable(&playbook, "#!/bin/sh\nexit 0\n");
        fs::write(root.join("site.yml"), "- hosts: localhost\n  tasks: []\n").unwrap();
        fs::write(
            root.join("hosts.ini"),
            "[all]\nlocalhost ansible_connection=local\n",
        )
        .unwrap();
        let ansible = root.join("ansible");
        executable(
            &ansible,
            r##"#!/bin/sh
if [ "$1" = "--version" ]; then echo 'ansible [core 2.18]'; exit 0; fi
if printf '%s' "$*" | grep -q -- '--list-hosts'; then
  printf '%s\n' '  hosts (1):' '    localhost'
  exit 0
fi
tree=''
command_text=''
while [ "$#" -gt 0 ]; do
  case "$1" in
    --tree) tree="$2"; shift 2 ;;
    --args) command_text="$2"; shift 2 ;;
    *) shift ;;
  esac
done
case "$command_text" in
  'ip -j -d link show') printf '%s' '{"changed":false,"stdout":"[{\"ifname\":\"eth0\",\"ifindex\":2,\"mtu\":1500,\"operstate\":\"UP\",\"flags\":[\"UP\"]}]"}' > "$tree/localhost" ;;
  'ip -j address show') printf '%s' '{"changed":false,"stdout":"[]"}' > "$tree/localhost" ;;
  'ip -j route show table all') printf '%s' '{"changed":false,"stdout":"[]"}' > "$tree/localhost" ;;
  'bridge -j vlan show') printf '%s' '{"changed":false,"stdout":"[]"}' > "$tree/localhost" ;;
  *) exit 1 ;;
esac
"##,
        );
        let runner = AnsibleRunner::new(&playbook, &root);
        let tenant_id = Uuid::new_v4();
        let resource_id = Uuid::new_v4();
        let request = AdapterRequest {
            tenant_id,
            resource_id,
            requested_capabilities: CapabilitySet::new([
                "state.read",
                "config.validate",
                "config.verify",
            ]),
            protocols: vec!["ansible".into()],
            target: json!({
                "tenant_id":tenant_id,
                "resource_id":resource_id,
                "playbook":"site.yml",
                "inventory":"hosts.ini",
                "limit":"localhost",
                "action":"set_mtu",
                "interface":"eth0",
                "mtu":1500
            }),
            credential: None,
        };
        let capabilities = runner.get_capabilities_for(&request).await;
        assert!(capabilities.contains_all(["state.read", "config.verify"]));
        assert!(!capabilities.contains("config.validate"));
        assert!(!capabilities.contains("config.apply"));
        assert!(!capabilities.contains("config.rollback"));
        let state = runner.get_state(&request).await.unwrap();
        assert_eq!(state.data["interfaces"][0]["mtu"], 1500);
        let verified = runner.verify(&request).await.unwrap();
        assert_eq!(verified.data["success"], true);
        assert_eq!(verified.data["expected"], 1500);
        let mismatch = AdapterRequest {
            target: json!({
                "tenant_id":tenant_id,
                "resource_id":resource_id,
                "inventory":"hosts.ini",
                "limit":"localhost",
                "action":"set_mtu",
                "interface":"eth0",
                "mtu":9000
            }),
            tenant_id,
            resource_id,
            requested_capabilities: request.requested_capabilities.clone(),
            protocols: request.protocols.clone(),
            credential: None,
        };
        let not_verified = runner.verify(&mismatch).await.unwrap();
        assert_eq!(not_verified.data["success"], false);
        assert_eq!(not_verified.data["actual"], 1500);

        let spoofed_identity = AdapterRequest {
            target: json!({
                "tenant_id":Uuid::new_v4(),
                "resource_id":resource_id,
                "inventory":"hosts.ini",
                "limit":"localhost",
                "action":"set_mtu",
                "interface":"eth0",
                "mtu":1500
            }),
            tenant_id,
            resource_id,
            requested_capabilities: request.requested_capabilities.clone(),
            protocols: request.protocols.clone(),
            credential: None,
        };
        assert_eq!(
            runner.get_state(&spoofed_identity).await.unwrap_err().code,
            "ansible_target_mismatch"
        );

        fs::write(root.join("dynamic.ini"), "#!/bin/sh\necho compromised\n").unwrap();
        assert_eq!(
            runner
                .validated_host(&json!({"inventory":"dynamic.ini","limit":"localhost"}))
                .unwrap_err()
                .code,
            "invalid_input"
        );

        fs::write(
            root.join("unsafe-vars.ini"),
            "[all]\nlocalhost ansible_connection=ssh ansible_ssh_common_args='-o ProxyCommand=evil'\n",
        )
        .unwrap();
        assert_eq!(
            runner
                .validated_host(&json!({"inventory":"unsafe-vars.ini","limit":"localhost"}))
                .unwrap_err()
                .code,
            "invalid_input",
            "inventory directives that could add connection hooks must be rejected"
        );

        fs::write(
            root.join("duplicate-host.ini"),
            "[all]\nlocalhost ansible_connection=local\n[other]\nlocalhost ansible_connection=local\n",
        )
        .unwrap();
        assert_eq!(
            runner
                .validated_host(&json!({"inventory":"duplicate-host.ini","limit":"localhost"}))
                .unwrap_err()
                .code,
            "ansible_target_ambiguous",
            "one Resource must map to one unique inventory host alias"
        );

        fs::write(
            root.join("resource-host.ini"),
            "[all]\nswitch-01 ansible_connection=ssh ansible_host=192.0.2.10\n",
        )
        .unwrap();
        assert!(
            runner
                .validated_host(&json!({
                    "inventory":"resource-host.ini",
                    "limit":"switch-01",
                    "management_address":"192.0.2.10"
                }))
                .is_ok()
        );
        fs::write(
            root.join("duplicate-address.ini"),
            "[all]\nswitch-01 ansible_connection=ssh ansible_host=192.0.2.10\nswitch-02 ansible_connection=ssh ansible_host=192.0.2.10\n",
        )
        .unwrap();
        assert_eq!(
            runner
                .validated_host(&json!({
                    "inventory":"duplicate-address.ini",
                    "limit":"switch-01",
                    "management_address":"192.0.2.10"
                }))
                .unwrap_err()
                .code,
            "ansible_target_ambiguous",
            "a Resource address must resolve to exactly one Inventory host alias"
        );

        assert_eq!(
            runner
                .validated_host(&json!({
                    "inventory":"resource-host.ini",
                    "limit":"switch-01",
                    "management_address":"192.0.2.99"
                }))
                .unwrap_err()
                .code,
            "ansible_target_mismatch",
            "the inventory's resolved address must match the Resource's authorized address"
        );
        assert_eq!(
            runner
                .validated_host(&json!({
                    "inventory":"resource-host.ini",
                    "limit":"switch-01"
                }))
                .unwrap_err()
                .code,
            "ansible_target_mismatch",
            "SSH inventory must not be used without an explicit Resource management address"
        );

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ansible_output_redaction_handles_short_overlapping_and_unicode_secrets() {
        let output = "stdout=x, ab, abc, abcdef, 秘密🗝; stderr=bc";
        let secrets = ["x", "ab", "abc", "abcdef", "bc", "秘密🗝"]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let redacted = super::redact_output(output, &secrets);
        assert_eq!(
            redacted.trim_end(),
            "stdout=[REDACTED], [REDACTED], [REDACTED], [REDACTED], [REDACTED]; stderr=[REDACTED]"
        );
        assert!(!redacted.contains("abcdef"));
        assert!(!redacted.contains("秘密🗝"));
    }

    #[test]
    fn desired_state_verification_checks_bridge_vlan_and_filtering() {
        let resource_id = Uuid::new_v4();
        let observed = normalize_linux_state(json!({
            "interfaces":[
                {"ifname":"eth0","ifindex":2,"mtu":1500,"operstate":"UP","flags":["UP"],"linkinfo":{"info_kind":"physical"}},
                {"ifname":"br0","ifindex":3,"mtu":1500,"operstate":"UP","flags":["UP"],"linkinfo":{"info_kind":"bridge","info_data":{"vlan_filtering":1}}}
            ],
            "addresses":[{"ifname":"eth0","addr_info":[{"family":"inet","local":"192.0.2.10","prefixlen":24}]}],
            "bridge_vlans":[{"ifname":"br0","vlans":[{"vlan":100},{"vlan":200}]}]
        }));

        let vlan_present = verify_linux_desired_state(
            &json!({"action":"add_bridge_vlan","interface":"br0","vlan_id":100}),
            &observed,
            resource_id,
        )
        .unwrap();
        assert_eq!(vlan_present["success"], true);
        let vlan_absent = verify_linux_desired_state(
            &json!({"action":"remove_bridge_vlan","interface":"br0","vlan_id":300}),
            &observed,
            resource_id,
        )
        .unwrap();
        assert_eq!(vlan_absent["success"], true);
        let wrong_vlan = verify_linux_desired_state(
            &json!({"action":"add_bridge_vlan","interface":"br0","vlan_id":300}),
            &observed,
            resource_id,
        )
        .unwrap();
        assert_eq!(wrong_vlan["success"], false);

        let filtering = verify_linux_desired_state(
            &json!({"action":"set_bridge_vlan_filtering","interface":"br0","enabled":true}),
            &observed,
            resource_id,
        )
        .unwrap();
        assert_eq!(filtering["success"], true);
        let absent_interface = verify_linux_desired_state(
            &json!({"action":"set_mtu","interface":"eth9","mtu":9000}),
            &observed,
            resource_id,
        )
        .unwrap();
        assert_eq!(absent_interface["success"], false);
        assert_eq!(
            absent_interface["error"],
            "the requested interface does not exist"
        );
    }

    #[test]
    fn bridge_port_leave_verification_requires_vlan_readback_and_no_port_entries() {
        let resource_id = Uuid::new_v4();
        let target = json!({
            "action":"set_bridge_port_membership",
            "interface":"eth0",
            "bridge_interface":"br0",
            "present":false
        });
        let detached = normalize_linux_state(json!({
            "interfaces":[
                {"ifname":"eth0","ifindex":2,"linkinfo":{"info_kind":"physical"}},
                {"ifname":"br0","ifindex":3,"linkinfo":{"info_kind":"bridge"}}
            ],
            "bridge_vlans":[],
            "bridge_vlans_available":true
        }));
        let verified = verify_linux_desired_state(&target, &detached, resource_id).unwrap();
        assert_eq!(verified["success"], true);

        let stale_vlan = normalize_linux_state(json!({
            "interfaces":[
                {"ifname":"eth0","ifindex":2,"linkinfo":{"info_kind":"physical"}},
                {"ifname":"br0","ifindex":3,"linkinfo":{"info_kind":"bridge"}}
            ],
            "bridge_vlans":[{"ifname":"eth0","vlans":[{"vlan":20}]}],
            "bridge_vlans_available":true
        }));
        let rejected = verify_linux_desired_state(&target, &stale_vlan, resource_id).unwrap();
        assert_eq!(rejected["success"], false);
        assert_eq!(
            rejected["error"],
            "Bridge Port Leave left VLAN memberships on a detached Port"
        );

        let unavailable = normalize_linux_state(json!({
            "interfaces":[
                {"ifname":"eth0","ifindex":2,"linkinfo":{"info_kind":"physical"}},
                {"ifname":"br0","ifindex":3,"linkinfo":{"info_kind":"bridge"}}
            ],
            "bridge_vlans":[],
            "bridge_vlans_available":false
        }));
        let rejected = verify_linux_desired_state(&target, &unavailable, resource_id).unwrap();
        assert_eq!(rejected["success"], false);
        assert_eq!(
            rejected["error"],
            "Bridge VLAN state is unavailable, so Port membership cannot be verified safely"
        );
    }

    #[test]
    fn address_add_and_remove_verification_checks_exact_interface_and_prefix() {
        let resource_id = Uuid::new_v4();
        let observed = normalize_linux_state(json!({
            "interfaces":[{"ifname":"eth0","ifindex":2,"mtu":1500,"flags":["UP"]}],
            "addresses":[{"ifname":"eth0","addr_info":[{
                "family":"inet6","local":"2001:db8::10","prefixlen":64,
                "scope":"global","protocol":"static",
                "valid_life_time":"forever","preferred_life_time":"forever"
            }]}]
        }));
        let add_present = verify_linux_desired_state(
            &json!({"action":"add_address","interface":"eth0","address":"2001:db8::10/64"}),
            &observed,
            resource_id,
        )
        .unwrap();
        assert_eq!(add_present["success"], true);
        let remove_present = verify_linux_desired_state(
            &json!({"action":"remove_address","interface":"eth0","address":"2001:db8::10/64"}),
            &observed,
            resource_id,
        )
        .unwrap();
        assert_eq!(remove_present["success"], false);

        let absent = normalize_linux_state(json!({
            "interfaces":[{"ifname":"eth0","ifindex":2,"mtu":1500,"flags":["UP"]}],
            "addresses":[]
        }));
        let add_absent = verify_linux_desired_state(
            &json!({"action":"add_address","interface":"eth0","address":"2001:db8::10/64"}),
            &absent,
            resource_id,
        )
        .unwrap();
        assert_eq!(add_absent["success"], false);
        let remove_absent = verify_linux_desired_state(
            &json!({"action":"remove_address","interface":"eth0","address":"2001:db8::10/64"}),
            &absent,
            resource_id,
        )
        .unwrap();
        assert_eq!(remove_absent["success"], true);

        let dynamic = normalize_linux_state(json!({
            "interfaces":[{"ifname":"eth0","ifindex":2,"mtu":1500,"flags":["UP"]}],
            "addresses":[{"ifname":"eth0","addr_info":[{
                "family":"inet6","local":"2001:db8::10","prefixlen":64,
                "flags":["temporary"],"valid_life_time":300,"preferred_life_time":200
            }]}]
        }));
        let protected_remove = verify_linux_desired_state(
            &json!({"action":"remove_address","interface":"eth0","address":"2001:db8::10/64"}),
            &dynamic,
            resource_id,
        )
        .unwrap();
        assert_eq!(protected_remove["success"], false);
        assert!(
            protected_remove["error"]
                .as_str()
                .unwrap()
                .contains("dynamic")
        );
    }
}
