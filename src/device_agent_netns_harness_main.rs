#[path = "device_agent.rs"]
mod device_agent;

use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

use chrono::Utc;
use ring::digest::{SHA256, digest};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use device_agent::{
    DeviceAgent, DeviceAgentClientConfig, DeviceAgentConfig, DeviceCommandEnvelope,
    DeviceCommandRequest, DeviceOperationStatus, DeviceResolutionRequest,
};

const WAIT_LIMIT: Duration = Duration::from_secs(20);

#[derive(Clone)]
struct AgentSpec {
    config: DeviceAgentConfig,
    client: DeviceAgentClientConfig,
    gate_dir: PathBuf,
    log_path: PathBuf,
    interface: String,
}

struct RunningAgent {
    spec: AgentSpec,
    child: Option<Child>,
}

impl RunningAgent {
    fn start(spec: AgentSpec, gate: Option<&str>) -> Result<Self, String> {
        let mut agent = Self { spec, child: None };
        agent.spawn(gate)?;
        Ok(agent)
    }

    fn spawn(&mut self, gate: Option<&str>) -> Result<(), String> {
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&self.spec.log_path)
            .map_err(|error| format!("open Agent log: {error}"))?;
        let stderr = log
            .try_clone()
            .map_err(|error| format!("clone Agent log: {error}"))?;
        let config = &self.spec.config;
        let mut command = Command::new(std::env::current_exe().map_err(|error| error.to_string())?);
        command
            .arg("agent")
            .env(
                "MARRON_DEVICE_AGENT_TENANT_ID",
                config.tenant_id.to_string(),
            )
            .env(
                "MARRON_DEVICE_AGENT_RESOURCE_ID",
                config.resource_id.to_string(),
            )
            .env(
                "MARRON_DEVICE_AGENT_DEVICE_IDENTITY",
                config.device_identity.to_string(),
            )
            .env(
                "MARRON_DEVICE_AGENT_DEVICE_EPOCH",
                config.device_epoch.to_string(),
            )
            .env("MARRON_DEVICE_AGENT_DATABASE_PATH", &config.database_path)
            .env("MARRON_DEVICE_AGENT_SOCKET_PATH", &config.socket_path)
            .env(
                "MARRON_DEVICE_AGENT_SHARED_KEY_FILE",
                &config.shared_key_file,
            )
            .env(
                "MARRON_DEVICE_AGENT_ALLOWED_INTERFACES",
                config.allowed_interfaces.join(","),
            )
            .env("MARRON_DEVICE_AGENT_IP_BINARY", &config.ip_binary)
            .env("MARRON_DEVICE_AGENT_BRIDGE_BINARY", &config.bridge_binary)
            .env("MARRON_DEVICE_AGENT_TEST_ALLOW_ISOLATED_NETNS", "1")
            .env("MARRON_DEVICE_AGENT_TEST_GATE_DIR", &self.spec.gate_dir)
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(stderr));
        if let Some(gate) = gate {
            command.env("MARRON_DEVICE_AGENT_TEST_GATE", gate);
        } else {
            command.env_remove("MARRON_DEVICE_AGENT_TEST_GATE");
        }
        self.child = Some(
            command
                .spawn()
                .map_err(|error| format!("start Device Agent: {error}"))?,
        );
        Ok(())
    }

    fn stop(&mut self) -> Result<(), String> {
        let Some(mut child) = self.child.take() else {
            return Ok(());
        };
        match child.kill() {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::InvalidInput => {}
            Err(error) => return Err(format!("stop Device Agent: {error}")),
        }
        child
            .wait()
            .map_err(|error| format!("wait for Device Agent exit: {error}"))?;
        Ok(())
    }

    fn is_alive(&mut self) -> bool {
        self.child
            .as_mut()
            .is_some_and(|child| child.try_wait().ok().flatten().is_none())
    }

    async fn restart(&mut self, gate: Option<&str>) -> Result<(), String> {
        self.stop()?;
        self.spawn(gate)?;
        wait_agent_ready(&self.spec.client).await?;
        Ok(())
    }
}

impl Drop for RunningAgent {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match std::env::args().nth(1).as_deref().unwrap_or("campaign") {
        "agent" => {
            let config = DeviceAgentConfig::from_env().map_err(std::io::Error::other)?;
            let agent = DeviceAgent::open(config)
                .await
                .map_err(|error| std::io::Error::other(error.to_string()))?;
            agent.serve().await?;
        }
        "campaign" => run_campaign().await.map_err(std::io::Error::other)?,
        _ => return Err("usage: marron-device-agent-netns-harness [campaign|agent]".into()),
    }
    Ok(())
}

async fn run_campaign() -> Result<(), String> {
    ensure_test_namespace()?;
    ensure_cap_net_admin()?;
    if std::env::var("MARRON_ENABLE_DEVICE_AGENT_MUTATIONS").as_deref() != Ok("1") {
        return Err("campaign requires MARRON_ENABLE_DEVICE_AGENT_MUTATIONS=1".into());
    }

    let root = std::env::temp_dir().join(format!("marron-device-agent-netns-{}", Uuid::new_v4()));
    fs::create_dir(&root).map_err(|error| format!("create campaign directory: {error}"))?;
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700))
        .map_err(|error| format!("protect campaign directory: {error}"))?;
    let result = run_campaign_in(&root).await;
    if let Err(error) = &result {
        eprintln!("Device Agent campaign failed: {error}");
        eprintln!("Agent logs and state retained at {}", root.display());
    } else {
        fs::remove_dir_all(&root)
            .map_err(|error| format!("remove completed campaign state: {error}"))?;
    }
    result
}

async fn run_campaign_in(root: &Path) -> Result<(), String> {
    let gates = root.join("gates");
    fs::create_dir(&gates).map_err(|error| format!("create gate directory: {error}"))?;
    fs::set_permissions(&gates, fs::Permissions::from_mode(0o700))
        .map_err(|error| format!("protect gate directory: {error}"))?;

    let wrapper = root.join("ip-test-wrapper");
    write_private(&wrapper, IP_WRAPPER.as_bytes(), 0o700)?;
    let control_dir = root.to_path_buf();
    let spec_a = create_agent_spec(root, &gates, &wrapper, "marron0", "a")?;
    let spec_b = create_agent_spec(root, &gates, &wrapper, "marron1", "b")?;
    provision_agent(&spec_a).await?;
    provision_agent(&spec_b).await?;

    let mut agent_a = RunningAgent::start(spec_a.clone(), None)?;
    let mut agent_b = RunningAgent::start(spec_b.clone(), None)?;
    wait_agent_ready(&spec_a.client).await?;
    wait_agent_ready(&spec_b.client).await?;
    println!("PASS: both Resource Agents are ready over protected Unix sockets");

    // Address mutation coverage is restricted to disposable dummy interfaces.
    let ipv4 = "192.0.2.10/24";
    let add_ipv4 = address_command(
        &spec_a,
        10,
        "add_address",
        ipv4,
        Some("global"),
        "apply",
        None,
    );
    let add_ipv4_id = add_ipv4.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, add_ipv4).await?,
        add_ipv4_id,
        "IPv4 Add",
    )?;
    assert_address_present(&spec_a.interface, ipv4, true).await?;

    let duplicate_ipv4 = address_command(
        &spec_a,
        11,
        "add_address",
        ipv4,
        Some("global"),
        "apply",
        None,
    );
    let duplicate_status =
        device_agent::submit_device_command(&spec_a.client, duplicate_ipv4).await?;
    if duplicate_status.status != "failed" {
        return Err(format!(
            "duplicate IPv4 Add should fail before dispatch, got {}",
            duplicate_status.status
        ));
    }
    assert_address_present(&spec_a.interface, ipv4, true).await?;

    let remove_ipv4 = address_command(&spec_a, 12, "remove_address", ipv4, None, "apply", None);
    let remove_ipv4_id = remove_ipv4.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, remove_ipv4).await?,
        remove_ipv4_id,
        "IPv4 Remove",
    )?;
    assert_address_present(&spec_a.interface, ipv4, false).await?;

    for (generation, cidr, scope) in [
        (13, "2001:db8::10/64", "global"),
        (15, "fe80::10/64", "link"),
    ] {
        let add = address_command(
            &spec_a,
            generation,
            "add_address",
            cidr,
            Some(scope),
            "apply",
            None,
        );
        let operation_id = add.envelope.operation_id;
        assert_succeeded(
            device_agent::submit_device_command(&spec_a.client, add).await?,
            operation_id,
            "IPv6 Add",
        )?;
        assert_address_present(&spec_a.interface, cidr, true).await?;
        let remove = address_command(
            &spec_a,
            generation + 1,
            "remove_address",
            cidr,
            None,
            "apply",
            None,
        );
        let remove_id = remove.envelope.operation_id;
        assert_succeeded(
            device_agent::submit_device_command(&spec_a.client, remove).await?,
            remove_id,
            "IPv6 Remove",
        )?;
        assert_address_present(&spec_a.interface, cidr, false).await?;
    }

    // Finite-lifetime address emulates an externally managed DHCP/RA address.
    let finite = Command::new("/usr/sbin/ip")
        .args([
            "address",
            "add",
            "198.51.100.10/24",
            "dev",
            &spec_a.interface,
            "valid_lft",
            "300",
            "preferred_lft",
            "200",
        ])
        .output()
        .map_err(|error| format!("create disposable finite-lifetime address: {error}"))?;
    if !finite.status.success() {
        return Err("could not create disposable finite-lifetime address".into());
    }
    let protected = address_command(
        &spec_a,
        17,
        "remove_address",
        "198.51.100.10/24",
        None,
        "apply",
        None,
    );
    let protected_status = device_agent::submit_device_command(&spec_a.client, protected).await?;
    if protected_status.status != "failed" {
        return Err(format!(
            "finite-lifetime address removal should fail, got {}",
            protected_status.status
        ));
    }
    assert_address_present(&spec_a.interface, "198.51.100.10/24", true).await?;
    let cleanup = Command::new("/usr/sbin/ip")
        .args([
            "address",
            "del",
            "198.51.100.10/24",
            "dev",
            &spec_a.interface,
        ])
        .status()
        .map_err(|error| format!("remove disposable finite-lifetime address: {error}"))?;
    if !cleanup.success() {
        return Err("could not clean up disposable finite-lifetime address".into());
    }

    // Exercise the endpoint's compensating Rollback phase.
    let rollback_address = "203.0.113.20/24";
    let rollback_add = address_command(
        &spec_a,
        18,
        "add_address",
        rollback_address,
        Some("global"),
        "apply",
        None,
    );
    let rollback_add_id = rollback_add.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, rollback_add).await?,
        rollback_add_id,
        "Rollback fixture Add",
    )?;
    let rollback_remove = address_command(
        &spec_a,
        19,
        "remove_address",
        rollback_address,
        None,
        "rollback",
        Some(rollback_add_id),
    );
    let rollback_remove_id = rollback_remove.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, rollback_remove).await?,
        rollback_remove_id,
        "address Rollback",
    )?;
    assert_address_present(&spec_a.interface, rollback_address, false).await?;
    println!(
        "PASS: IPv4 / IPv6 Add, Remove, duplicate rejection, finite-lifetime protection, and fenced Rollback in disposable netns"
    );

    let first = command(&spec_a, 20, 1400);
    let first_id = first.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, first.clone()).await?,
        first_id,
        "first command",
    )?;
    assert_mtu("marron0", 1400).await?;

    let wrapper_log = fs::read_to_string(root.join("ip-command.log")).unwrap_or_default();
    let expected = "link set dev marron0 mtu 1400";
    if wrapper_log.lines().filter(|line| *line == expected).count() != 1 {
        return Err("first command did not execute exactly once".into());
    }
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, first.clone()).await?,
        first_id,
        "duplicate command",
    )?;
    let same_generation = command_with_ids(&spec_a, 20, 1410, Uuid::new_v4());
    expect_error(
        device_agent::submit_device_command(&spec_a.client, same_generation).await,
        "generation_conflict",
        "second operation at the same generation",
    )?;
    let stale = command_with_ids(&spec_a, 19, 1420, Uuid::new_v4());
    expect_error(
        device_agent::submit_device_command(&spec_a.client, stale).await,
        "stale_fence",
        "older generation",
    )?;
    let wrapper_log = fs::read_to_string(root.join("ip-command.log")).unwrap_or_default();
    if wrapper_log.lines().filter(|line| *line == expected).count() != 1 {
        return Err("duplicate / stale requests caused a second device command".into());
    }

    let mut wrong_identity_client = spec_a.client.clone();
    wrong_identity_client.device_identity = Uuid::new_v4();
    let wrong_identity_command = command(&spec_a, 21, 1411);
    let wrong_identity_operation_id = wrong_identity_command.envelope.operation_id;
    let mut wrong_identity_command = wrong_identity_command;
    wrong_identity_command.envelope.device_identity = wrong_identity_client.device_identity;
    let identity_error =
        match device_agent::submit_device_command(&wrong_identity_client, wrong_identity_command)
            .await
        {
            Ok(_) => {
                return Err(
                    "Agent accepted a signed command for a different device identity".into(),
                );
            }
            Err(error) => error,
        };
    if !identity_error.contains("HTTP 403") {
        return Err(format!(
            "wrong device identity was not rejected by the enrolled Agent: {identity_error}"
        ));
    }
    if device_agent::lookup_device_operation_status(&spec_a.client, wrong_identity_operation_id)
        .await?
        .is_some()
    {
        return Err("wrong-identity command was persisted in the enrolled Agent ledger".into());
    }

    let mut wrong_epoch_client = spec_a.client.clone();
    wrong_epoch_client.device_epoch = Uuid::new_v4();
    let wrong_epoch_command = command(&spec_a, 21, 1412);
    let wrong_epoch_operation_id = wrong_epoch_command.envelope.operation_id;
    let mut wrong_epoch_command = wrong_epoch_command;
    wrong_epoch_command.envelope.device_epoch = wrong_epoch_client.device_epoch;
    let epoch_error =
        match device_agent::submit_device_command(&wrong_epoch_client, wrong_epoch_command).await {
            Ok(_) => {
                return Err("Agent accepted a signed command for a different device epoch".into());
            }
            Err(error) => error,
        };
    if !epoch_error.contains("HTTP 403") {
        return Err(format!(
            "wrong device epoch was not rejected by the enrolled Agent: {epoch_error}"
        ));
    }
    if device_agent::lookup_device_operation_status(&spec_a.client, wrong_epoch_operation_id)
        .await?
        .is_some()
    {
        return Err("wrong-epoch command was persisted in the enrolled Agent ledger".into());
    }

    let wrapper_log = fs::read_to_string(root.join("ip-command.log")).unwrap_or_default();
    if wrapper_log.lines().filter(|line| *line == expected).count() != 1 {
        return Err("identity / epoch mismatch caused an unexpected device command".into());
    }
    println!(
        "PASS: duplicate and stale generations plus signed identity / epoch mismatches are rejected"
    );

    set_ip_gate(&control_dir, "link set dev marron0 mtu 1300", "before")?;
    let lower = command(&spec_a, 21, 1300);
    let lower_id = lower.envelope.operation_id;
    let lower_client = spec_a.client.clone();
    let lower_task =
        tokio::spawn(
            async move { device_agent::submit_device_command(&lower_client, lower).await },
        );
    wait_file(&root.join("ip-command-entered"), &mut agent_a).await?;
    let higher = command(&spec_a, 22, 1350);
    let higher_client = spec_a.client.clone();
    let higher_task =
        tokio::spawn(
            async move { device_agent::submit_device_command(&higher_client, higher).await },
        );
    sleep(Duration::from_millis(250)).await;
    if higher_task.is_finished() {
        return Err("higher generation bypassed the active Resource mutation queue".into());
    }
    touch(&root.join("ip-command-release"))?;
    assert_succeeded(
        lower_task
            .await
            .map_err(|error| format!("join lower generation request: {error}"))??,
        lower_id,
        "serialized lower generation",
    )?;
    let higher_status = timeout(WAIT_LIMIT, higher_task)
        .await
        .map_err(|_| "higher generation did not finish after queue release".to_owned())?
        .map_err(|error| format!("join higher generation request: {error}"))??;
    if higher_status.status != "succeeded" {
        return Err(format!(
            "higher generation ended as {}",
            higher_status.status
        ));
    }
    assert_mtu("marron0", 1350).await?;
    clear_ip_gate(&control_dir)?;
    println!("PASS: concurrent Resource commands serialize in generation order");

    let accepted = command(&spec_a, 23, 1460);
    let accepted_id = accepted.envelope.operation_id;
    agent_a.restart(Some("after-accept")).await?;
    let accepted_client = spec_a.client.clone();
    let accepted_task = tokio::spawn(async move {
        device_agent::submit_device_command(&accepted_client, accepted).await
    });
    wait_file(
        &gates.join(format!("after-accept-{accepted_id}.entered")),
        &mut agent_a,
    )
    .await?;
    agent_a.stop()?;
    let _ = timeout(Duration::from_secs(7), accepted_task).await;
    agent_a.restart(None).await?;
    let recovered = wait_status(&spec_a.client, accepted_id, "succeeded").await?;
    assert_succeeded(recovered, accepted_id, "accepted command restart recovery")?;
    assert_mtu("marron0", 1460).await?;
    println!("PASS: an accepted command resumes after Agent restart with the same operation ID");

    let lost_reply = command(&spec_a, 24, 1470);
    let lost_reply_id = lost_reply.envelope.operation_id;
    agent_a.restart(Some("before-command-response")).await?;
    let lost_reply_client = spec_a.client.clone();
    let lost_reply_task = tokio::spawn(async move {
        device_agent::submit_device_command(&lost_reply_client, lost_reply).await
    });
    wait_file(
        &gates.join(format!("before-command-response-{lost_reply_id}.entered")),
        &mut agent_a,
    )
    .await?;
    let reconciled = timeout(Duration::from_secs(9), lost_reply_task)
        .await
        .map_err(|_| "Core-side client did not recover the withheld Agent response".to_owned())?
        .map_err(|error| format!("join lost-response client: {error}"))??;
    assert_succeeded(reconciled, lost_reply_id, "lost-response status lookup")?;
    touch(&gates.join(format!("before-command-response-{lost_reply_id}.release")))?;
    assert_mtu("marron0", 1470).await?;
    println!(
        "PASS: a withheld HTTP response is reconciled by status lookup for the same operation ID"
    );

    set_ip_gate(&control_dir, "link set dev marron0 mtu 1480", "after")?;
    let interrupted = command(&spec_a, 25, 1480);
    let interrupted_id = interrupted.envelope.operation_id;
    let interrupted_client = spec_a.client.clone();
    let interrupted_task = tokio::spawn(async move {
        device_agent::submit_device_command(&interrupted_client, interrupted).await
    });
    wait_file(&root.join("ip-command-applied"), &mut agent_a).await?;
    let in_progress = device_agent::lookup_device_operation_status(&spec_a.client, interrupted_id)
        .await?
        .ok_or_else(|| "status lookup lost the running command".to_owned())?;
    if in_progress.status != "running" {
        return Err(format!(
            "expected running before crash, got {}",
            in_progress.status
        ));
    }
    agent_a.stop()?;
    let _ = timeout(Duration::from_secs(7), interrupted_task).await;
    clear_ip_gate(&control_dir)?;
    agent_a.restart(None).await?;
    let unknown = wait_status(&spec_a.client, interrupted_id, "unknown").await?;
    if unknown.status != "unknown" {
        return Err(format!(
            "interrupted command was not recovered as unknown: {}",
            unknown.status
        ));
    }
    assert_mtu("marron0", 1480).await?;
    let blocked = command(&spec_a, 26, 1490);
    expect_error(
        device_agent::submit_device_command(&spec_a.client, blocked).await,
        "resource_blocked",
        "higher generation while an earlier command is unknown",
    )?;
    resolve_succeeded(&spec_a, interrupted_id).await?;
    let after_resolution = command(&spec_a, 26, 1490);
    let after_resolution_id = after_resolution.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, after_resolution).await?,
        after_resolution_id,
        "command after explicit reconciliation",
    )?;
    assert_mtu("marron0", 1490).await?;
    println!(
        "PASS: restart during a device write yields unknown, blocks later writes, and requires signed reconciliation"
    );

    let resource_b_first = command(&spec_b, 1, 1410);
    let resource_b_first_id = resource_b_first.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, resource_b_first).await?,
        resource_b_first_id,
        "second Resource first command",
    )?;
    set_ip_gate(&control_dir, "link set dev marron1 mtu 1450", "after")?;
    let resource_b_partial = command(&spec_b, 2, 1450);
    let resource_b_partial_id = resource_b_partial.envelope.operation_id;
    let partial_client = spec_b.client.clone();
    let partial_task = tokio::spawn(async move {
        device_agent::submit_device_command(&partial_client, resource_b_partial).await
    });
    wait_file(&root.join("ip-command-applied"), &mut agent_b).await?;
    let resource_a_terminal =
        device_agent::lookup_device_operation_status(&spec_a.client, after_resolution_id)
            .await?
            .ok_or_else(|| "first Resource status disappeared".to_owned())?;
    let resource_b_running =
        device_agent::lookup_device_operation_status(&spec_b.client, resource_b_partial_id)
            .await?
            .ok_or_else(|| "second Resource status disappeared".to_owned())?;
    if resource_a_terminal.status != "succeeded" || resource_b_running.status != "running" {
        return Err(format!(
            "two-Resource partial state mismatch: Resource A={}, Resource B={}",
            resource_a_terminal.status, resource_b_running.status
        ));
    }
    agent_b.stop()?;
    let _ = timeout(Duration::from_secs(7), partial_task).await;
    clear_ip_gate(&control_dir)?;
    agent_b.restart(None).await?;
    let resource_b_unknown = wait_status(&spec_b.client, resource_b_partial_id, "unknown").await?;
    if resource_b_unknown.status != "unknown" {
        return Err("partial Resource command was not recovered as unknown".into());
    }
    let resource_a_still_succeeded =
        device_agent::lookup_device_operation_status(&spec_a.client, after_resolution_id)
            .await?
            .ok_or_else(|| "completed Resource A command disappeared".to_owned())?;
    if resource_a_still_succeeded.status != "succeeded" {
        return Err(
            "completed Resource A command changed status during Resource B recovery".into(),
        );
    }
    assert_mtu("marron0", 1490).await?;
    assert_mtu("marron1", 1450).await?;
    let blocked_b = command(&spec_b, 3, 1460);
    expect_error(
        device_agent::submit_device_command(&spec_b.client, blocked_b).await,
        "resource_blocked",
        "partial Resource B unresolved command",
    )?;
    resolve_succeeded(&spec_b, resource_b_partial_id).await?;
    let resource_b_final = command(&spec_b, 3, 1460);
    let resource_b_final_id = resource_b_final.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, resource_b_final).await?,
        resource_b_final_id,
        "Resource B after explicit reconciliation",
    )?;
    assert_mtu("marron1", 1460).await?;

    // Linux removes IPv4 secondary addresses with their primary when
    // promote_secondaries is disabled. The Agent must refuse that collateral
    // change and still permit removing a secondary on its own.
    let primary = "198.51.100.20/24";
    let secondary = "198.51.100.21/24";
    for (generation, cidr) in [(4, primary), (5, secondary)] {
        let add = address_command(
            &spec_b,
            generation,
            "add_address",
            cidr,
            Some("global"),
            "apply",
            None,
        );
        let operation_id = add.envelope.operation_id;
        assert_succeeded(
            device_agent::submit_device_command(&spec_b.client, add).await?,
            operation_id,
            "IPv4 primary / secondary Add",
        )?;
        assert_address_present(&spec_b.interface, cidr, true).await?;
    }
    let remove_primary =
        address_command(&spec_b, 6, "remove_address", primary, None, "apply", None);
    let blocked_primary =
        device_agent::submit_device_command(&spec_b.client, remove_primary).await?;
    if blocked_primary.status != "failed" {
        return Err(format!(
            "removing an IPv4 primary with dependents should fail, got {}",
            blocked_primary.status
        ));
    }
    assert_address_present(&spec_b.interface, primary, true).await?;
    assert_address_present(&spec_b.interface, secondary, true).await?;

    let remove_secondary =
        address_command(&spec_b, 7, "remove_address", secondary, None, "apply", None);
    let remove_secondary_id = remove_secondary.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, remove_secondary).await?,
        remove_secondary_id,
        "IPv4 secondary Remove",
    )?;
    assert_address_present(&spec_b.interface, secondary, false).await?;
    assert_address_present(&spec_b.interface, primary, true).await?;
    let remove_primary =
        address_command(&spec_b, 8, "remove_address", primary, None, "apply", None);
    let remove_primary_id = remove_primary.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, remove_primary).await?,
        remove_primary_id,
        "IPv4 primary Remove after secondary cleanup",
    )?;
    assert_address_present(&spec_b.interface, primary, false).await?;

    // Verify the inverse direction too. Removing an address and then
    // compensating with an Add must restore it through the fenced Rollback.
    let rollback_address = "203.0.113.30/24";
    let add_for_remove_rollback = address_command(
        &spec_b,
        9,
        "add_address",
        rollback_address,
        Some("global"),
        "apply",
        None,
    );
    let add_for_remove_rollback_id = add_for_remove_rollback.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, add_for_remove_rollback).await?,
        add_for_remove_rollback_id,
        "Remove Rollback fixture Add",
    )?;
    let remove_for_rollback = address_command(
        &spec_b,
        10,
        "remove_address",
        rollback_address,
        None,
        "apply",
        None,
    );
    let remove_for_rollback_id = remove_for_rollback.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, remove_for_rollback).await?,
        remove_for_rollback_id,
        "Remove Rollback fixture Remove",
    )?;
    assert_address_present(&spec_b.interface, rollback_address, false).await?;
    let restore_removed_address = address_command(
        &spec_b,
        11,
        "add_address",
        rollback_address,
        Some("global"),
        "rollback",
        Some(remove_for_rollback_id),
    );
    let restore_removed_address_id = restore_removed_address.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, restore_removed_address).await?,
        restore_removed_address_id,
        "Remove Rollback restore Add",
    )?;
    assert_address_present(&spec_b.interface, rollback_address, true).await?;
    let cleanup_restored_address = address_command(
        &spec_b,
        12,
        "remove_address",
        rollback_address,
        None,
        "apply",
        None,
    );
    let cleanup_restored_address_id = cleanup_restored_address.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, cleanup_restored_address).await?,
        cleanup_restored_address_id,
        "Remove Rollback fixture cleanup",
    )?;
    assert_address_present(&spec_b.interface, rollback_address, false).await?;
    println!(
        "PASS: IPv4 primary removal preserves dependent secondary addresses and both address Rollback directions are fenced"
    );

    println!("PASS: two independent Resources retain separate outcomes during a partial failure");

    run_netns_ip(&[
        "link",
        "add",
        "marronbr0",
        "type",
        "bridge",
        "vlan_filtering",
        "0",
    ])
    .await?;
    run_netns_ip(&["link", "set", "marronbr0", "up"]).await?;
    run_netns_ip(&["link", "set", "marron0", "master", "marronbr0"]).await?;
    let bridge_scope_bypass = command_for_intent(
        &spec_b,
        100,
        json!({"action":"set_bridge_vlan_membership","interface":"marron1","bridge_interface":"marronoutside","vlan_id":20,"present":true,"tagged":true,"pvid":false}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    expect_error(
        device_agent::submit_device_command(&spec_b.client, bridge_scope_bypass).await,
        "bridge_interface_out_of_scope",
        "Bridge VLAN mutation outside the Agent enrollment's Bridge scope",
    )?;
    let port_bridge_scope_bypass = command_for_intent(
        &spec_b,
        106,
        json!({"action":"set_bridge_port_membership","interface":"marron1","bridge_interface":"marronoutside","present":true}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    expect_error(
        device_agent::submit_device_command(&spec_b.client, port_bridge_scope_bypass).await,
        "bridge_interface_out_of_scope",
        "Bridge Port Join outside the Agent enrollment's Bridge scope",
    )?;

    let filtering = command_for_intent(
        &spec_a,
        100,
        json!({"action":"set_bridge_vlan_filtering","interface":"marronbr0","enabled":true}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let filtering_id = filtering.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, filtering).await?,
        filtering_id,
        "enable Bridge VLAN filtering",
    )?;
    assert_vlan_membership("marron0", 1, Some((false, true))).await?;

    let tagged = command_for_intent(
        &spec_a,
        101,
        json!({"action":"set_bridge_vlan_membership","interface":"marron0","bridge_interface":"marronbr0","vlan_id":20,"present":true,"tagged":true,"pvid":false}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let tagged_id = tagged.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, tagged).await?,
        tagged_id,
        "add tagged Bridge VLAN membership",
    )?;
    assert_vlan_membership("marron0", 20, Some((true, false))).await?;

    let pvid_change = command_for_intent(
        &spec_a,
        102,
        json!({"action":"set_bridge_vlan_membership","interface":"marron0","bridge_interface":"marronbr0","vlan_id":20,"present":true,"tagged":false,"pvid":true}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let pvid_change_id = pvid_change.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, pvid_change).await?,
        pvid_change_id,
        "change Bridge VLAN membership to untagged PVID",
    )?;
    assert_vlan_membership("marron0", 20, Some((false, true))).await?;
    assert_vlan_membership("marron0", 1, Some((false, false))).await?;

    let restore_tagged = command_for_intent(
        &spec_a,
        103,
        json!({"action":"set_bridge_vlan_membership","interface":"marron0","bridge_interface":"marronbr0","vlan_id":20,"present":true,"tagged":true,"pvid":false,"previous_pvid_vlan_id":1}),
        Uuid::new_v4(),
        "rollback",
        Some(pvid_change_id),
    );
    let restore_tagged_id = restore_tagged.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, restore_tagged).await?,
        restore_tagged_id,
        "compensating Bridge VLAN tagged-state Rollback",
    )?;
    assert_vlan_membership("marron0", 20, Some((true, false))).await?;
    assert_vlan_membership("marron0", 1, Some((false, true))).await?;

    let add_temporary_pvid = command_for_intent(
        &spec_a,
        104,
        json!({"action":"set_bridge_vlan_membership","interface":"marron0","bridge_interface":"marronbr0","vlan_id":300,"present":true,"tagged":false,"pvid":true}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let add_temporary_pvid_id = add_temporary_pvid.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, add_temporary_pvid).await?,
        add_temporary_pvid_id,
        "add temporary PVID for removal Rollback",
    )?;
    let remove_temporary_pvid = command_for_intent(
        &spec_a,
        105,
        json!({"action":"set_bridge_vlan_membership","interface":"marron0","bridge_interface":"marronbr0","vlan_id":300,"present":false,"tagged":true,"pvid":false,"previous_pvid_vlan_id":1}),
        Uuid::new_v4(),
        "rollback",
        Some(add_temporary_pvid_id),
    );
    let remove_temporary_pvid_id = remove_temporary_pvid.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_a.client, remove_temporary_pvid).await?,
        remove_temporary_pvid_id,
        "compensating Bridge VLAN membership removal Rollback",
    )?;
    assert_vlan_membership("marron0", 300, None).await?;
    assert_vlan_membership("marron0", 20, Some((true, false))).await?;
    assert_vlan_membership("marron0", 1, Some((false, true))).await?;

    // Bridge Port Join / Leave is exercised on the second disposable Resource.
    let port_with_address = "192.0.2.44/24";
    run_netns_ip(&[
        "address",
        "add",
        port_with_address,
        "dev",
        &spec_b.interface,
    ])
    .await?;
    let join_with_address = command_for_intent(
        &spec_b,
        107,
        json!({"action":"set_bridge_port_membership","interface":"marron1","bridge_interface":"marronbr0","present":true}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let rejected_address =
        device_agent::submit_device_command(&spec_b.client, join_with_address).await?;
    if rejected_address.status != "failed" {
        return Err(format!(
            "Bridge Port Join with a global address should fail, got {}",
            rejected_address.status
        ));
    }
    assert_bridge_port_master("marron1", None).await?;
    run_netns_ip(&[
        "address",
        "del",
        port_with_address,
        "dev",
        &spec_b.interface,
    ])
    .await?;

    run_netns_ip(&[
        "route",
        "add",
        "198.51.100.0/24",
        "dev",
        &spec_b.interface,
        "scope",
        "link",
    ])
    .await?;
    let join_with_route = command_for_intent(
        &spec_b,
        108,
        json!({"action":"set_bridge_port_membership","interface":"marron1","bridge_interface":"marronbr0","present":true}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let rejected_route =
        device_agent::submit_device_command(&spec_b.client, join_with_route).await?;
    if rejected_route.status != "failed" {
        return Err(format!(
            "Bridge Port Join with a non-link-local route should fail, got {}",
            rejected_route.status
        ));
    }
    assert_bridge_port_master("marron1", None).await?;
    run_netns_ip(&["route", "del", "198.51.100.0/24", "dev", &spec_b.interface]).await?;

    let join_port = command_for_intent(
        &spec_b,
        109,
        json!({"action":"set_bridge_port_membership","interface":"marron1","bridge_interface":"marronbr0","present":true}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let join_port_id = join_port.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, join_port).await?,
        join_port_id,
        "Bridge Port Join",
    )?;
    assert_bridge_port_master("marron1", Some("marronbr0")).await?;

    let add_port_vlan = command_for_intent(
        &spec_b,
        110,
        json!({"action":"set_bridge_vlan_membership","interface":"marron1","bridge_interface":"marronbr0","vlan_id":20,"present":true,"tagged":true,"pvid":false}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let add_port_vlan_id = add_port_vlan.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, add_port_vlan).await?,
        add_port_vlan_id,
        "Bridge Port tagged VLAN fixture",
    )?;
    let set_port_pvid = command_for_intent(
        &spec_b,
        111,
        json!({"action":"set_bridge_vlan_membership","interface":"marron1","bridge_interface":"marronbr0","vlan_id":30,"present":true,"tagged":false,"pvid":true}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let set_port_pvid_id = set_port_pvid.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, set_port_pvid).await?,
        set_port_pvid_id,
        "Bridge Port previous PVID fixture",
    )?;
    let prior_port_vlans = read_port_vlan_restore_state("marron1").await?;
    if prior_port_vlans
        .as_array()
        .is_none_or(|entries| entries.len() < 3)
    {
        return Err("Bridge Port rollback fixture did not contain its full VLAN state".into());
    }

    let leave_port = command_for_intent(
        &spec_b,
        112,
        json!({"action":"set_bridge_port_membership","interface":"marron1","bridge_interface":"marronbr0","present":false}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let leave_port_id = leave_port.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, leave_port).await?,
        leave_port_id,
        "Bridge Port Leave",
    )?;
    assert_bridge_port_master("marron1", None).await?;
    assert_port_vlan_restore_state("marron1", &json!([])).await?;

    let restore_port = command_for_intent(
        &spec_b,
        113,
        json!({"action":"set_bridge_port_membership","interface":"marron1","bridge_interface":"marronbr0","present":true,"restore_vlans":prior_port_vlans}),
        Uuid::new_v4(),
        "rollback",
        Some(leave_port_id),
    );
    let restore_port_id = restore_port.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, restore_port).await?,
        restore_port_id,
        "Bridge Port Leave compensating Rollback",
    )?;
    assert_bridge_port_master("marron1", Some("marronbr0")).await?;
    assert_port_vlan_restore_state("marron1", &prior_port_vlans).await?;

    let cleanup_port_leave = command_for_intent(
        &spec_b,
        114,
        json!({"action":"set_bridge_port_membership","interface":"marron1","bridge_interface":"marronbr0","present":false}),
        Uuid::new_v4(),
        "apply",
        None,
    );
    let cleanup_port_leave_id = cleanup_port_leave.envelope.operation_id;
    assert_succeeded(
        device_agent::submit_device_command(&spec_b.client, cleanup_port_leave).await?,
        cleanup_port_leave_id,
        "Bridge Port fixture cleanup Leave",
    )?;
    assert_bridge_port_master("marron1", None).await?;
    println!(
        "PASS: Bridge VLAN filtering, tagged / untagged PVID changes, Port Join / Leave, L3 preconditions, VLAN restoration, and fenced Rollback"
    );

    agent_a.stop()?;
    agent_b.stop()?;
    println!("All Disposable Network Namespace Device Agent checks passed.");
    Ok(())
}

fn create_agent_spec(
    root: &Path,
    gates: &Path,
    wrapper: &Path,
    interface: &str,
    label: &str,
) -> Result<AgentSpec, String> {
    let directory = root.join(label);
    let state = directory.join("state");
    let socket = directory.join("socket");
    fs::create_dir_all(&state).map_err(|error| format!("create Agent state dir: {error}"))?;
    fs::create_dir_all(&socket).map_err(|error| format!("create Agent socket dir: {error}"))?;
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
        .map_err(|error| format!("protect Agent dir: {error}"))?;
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700))
        .map_err(|error| format!("protect Agent state dir: {error}"))?;
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o700))
        .map_err(|error| format!("protect Agent socket dir: {error}"))?;
    let key_path = state.join("agent.key");
    let mut key = [0_u8; 32];
    File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut key))
        .map_err(|error| format!("read random Agent key: {error}"))?;
    write_private(&key_path, &key, 0o600)?;

    let tenant_id = Uuid::new_v4();
    let resource_id = Uuid::new_v4();
    let device_identity = Uuid::new_v4();
    let device_epoch = Uuid::new_v4();
    let database_path = state.join("agent.sqlite");
    let socket_path = socket.join("agent.sock");
    let config = DeviceAgentConfig {
        tenant_id,
        resource_id,
        device_identity,
        device_epoch,
        database_path,
        socket_path,
        shared_key_file: key_path,
        allowed_interfaces: vec![interface.to_owned(), "marronbr0".to_owned()],
        ip_binary: wrapper.to_path_buf(),
        bridge_binary: PathBuf::from("/usr/sbin/bridge"),
    };
    let client = DeviceAgentClientConfig {
        tenant_id,
        resource_id,
        device_identity,
        device_epoch,
        socket_path: config.socket_path.clone(),
        shared_key_file: config.shared_key_file.clone(),
    };
    Ok(AgentSpec {
        config,
        client,
        gate_dir: gates.to_path_buf(),
        log_path: directory.join("agent.log"),
        interface: interface.to_owned(),
    })
}

async fn provision_agent(spec: &AgentSpec) -> Result<(), String> {
    DeviceAgent::provision(spec.config.clone()).await
}

fn command(spec: &AgentSpec, generation: i64, mtu: u64) -> DeviceCommandRequest {
    command_with_ids(spec, generation, mtu, Uuid::new_v4())
}

fn command_with_ids(
    spec: &AgentSpec,
    generation: i64,
    mtu: u64,
    operation_id: Uuid,
) -> DeviceCommandRequest {
    let intent = json!({
        "action": "set_mtu",
        "interface": spec.interface,
        "mtu": mtu,
    });
    command_for_intent(spec, generation, intent, operation_id, "apply", None)
}

fn command_for_intent(
    spec: &AgentSpec,
    generation: i64,
    intent: Value,
    operation_id: Uuid,
    phase: &str,
    compensates_operation_id: Option<Uuid>,
) -> DeviceCommandRequest {
    let intent_digest = digest_hex(&serde_json::to_vec(&intent).expect("serialize intent"));
    let issued_at = Utc::now();
    DeviceCommandRequest {
        envelope: DeviceCommandEnvelope {
            schema_version: 1,
            tenant_id: spec.client.tenant_id,
            resource_id: spec.client.resource_id,
            device_identity: spec.client.device_identity,
            device_epoch: spec.client.device_epoch,
            operation_run_id: Uuid::new_v4(),
            operation_id,
            phase: phase.into(),
            step_id: Uuid::new_v4(),
            ownership_generation: generation,
            // Compensating Rollback must retain the original Apply Plan
            // Digest. The ownership generation fences each command separately.
            plan_digest: digest_hex(format!("plan-{}", spec.client.resource_id).as_bytes()),
            intent_digest,
            actor_principal_id: Uuid::new_v4(),
            issued_at,
            expires_at: issued_at + chrono::Duration::minutes(5),
            compensates_operation_id,
            retries_operation_id: None,
            request_signature: String::new(),
        },
        intent,
    }
}

fn address_command(
    spec: &AgentSpec,
    generation: i64,
    action: &str,
    cidr: &str,
    scope: Option<&str>,
    phase: &str,
    compensates_operation_id: Option<Uuid>,
) -> DeviceCommandRequest {
    let mut intent = serde_json::Map::new();
    intent.insert("action".into(), json!(action));
    intent.insert("interface".into(), json!(spec.interface));
    intent.insert("address".into(), json!(cidr));
    if let Some(scope) = scope {
        intent.insert("scope".into(), json!(scope));
    }
    let intent = Value::Object(intent);
    let operation_id = Uuid::new_v4();
    let issued_at = Utc::now();
    let intent_digest = digest_hex(&serde_json::to_vec(&intent).expect("serialize address intent"));
    DeviceCommandRequest {
        envelope: DeviceCommandEnvelope {
            schema_version: 1,
            tenant_id: spec.client.tenant_id,
            resource_id: spec.client.resource_id,
            device_identity: spec.client.device_identity,
            device_epoch: spec.client.device_epoch,
            operation_run_id: Uuid::new_v4(),
            operation_id,
            phase: phase.into(),
            step_id: Uuid::new_v4(),
            ownership_generation: generation,
            plan_digest: digest_hex(format!("address-plan-{}", spec.client.resource_id).as_bytes()),
            intent_digest,
            actor_principal_id: Uuid::new_v4(),
            issued_at,
            expires_at: issued_at + chrono::Duration::minutes(5),
            compensates_operation_id,
            retries_operation_id: None,
            request_signature: String::new(),
        },
        intent,
    }
}

async fn assert_address_present(interface: &str, cidr: &str, expected: bool) -> Result<(), String> {
    let (host, prefix) = cidr
        .split_once('/')
        .ok_or_else(|| format!("invalid test CIDR {cidr}"))?;
    let expected_ip = host
        .parse::<std::net::IpAddr>()
        .map_err(|error| error.to_string())?;
    let expected_prefix = prefix.parse::<u64>().map_err(|error| error.to_string())?;
    let output = Command::new("/usr/sbin/ip")
        .args(["-j", "address", "show", "dev", interface])
        .output()
        .map_err(|error| format!("inspect disposable interface {interface}: {error}"))?;
    if !output.status.success() {
        return Err(format!("could not inspect addresses for {interface}"));
    }
    let value: Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("parse {interface} addresses: {error}"))?;
    let present = value
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|item| {
            item.get("addr_info")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .any(|item| {
            item.get("local")
                .and_then(Value::as_str)
                .and_then(|local| local.parse::<std::net::IpAddr>().ok())
                == Some(expected_ip)
                && item.get("prefixlen").and_then(Value::as_u64) == Some(expected_prefix)
        });
    if present != expected {
        return Err(format!(
            "{interface} address {cidr} expected present={expected}, got {present}"
        ));
    }
    Ok(())
}

async fn wait_agent_ready(config: &DeviceAgentClientConfig) -> Result<(), String> {
    timeout(WAIT_LIMIT, async {
        loop {
            if device_agent::device_agent_available(config).await {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| "Device Agent did not become ready".to_owned())
}

async fn wait_status(
    config: &DeviceAgentClientConfig,
    operation_id: Uuid,
    expected: &str,
) -> Result<DeviceOperationStatus, String> {
    timeout(WAIT_LIMIT, async {
        loop {
            if let Ok(Some(status)) =
                device_agent::lookup_device_operation_status(config, operation_id).await
                && status.status == expected
            {
                return Some(status);
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| format!("Agent operation {operation_id} did not reach {expected}"))?
    .ok_or_else(|| format!("Agent operation {operation_id} status was not returned"))
}

async fn resolve_succeeded(spec: &AgentSpec, operation_id: Uuid) -> Result<(), String> {
    let issued_at = Utc::now();
    let status = device_agent::submit_device_resolution(
        &spec.client,
        DeviceResolutionRequest {
            schema_version: 1,
            resolution_id: Uuid::new_v4(),
            operation_id,
            tenant_id: spec.client.tenant_id,
            resource_id: spec.client.resource_id,
            device_identity: spec.client.device_identity,
            device_epoch: spec.client.device_epoch,
            actor_principal_id: Uuid::new_v4(),
            decision: "confirmed_succeeded".into(),
            rationale: "Disposable namespace inspection confirmed the target state.".into(),
            evidence_digest: digest_hex(format!("observed:{operation_id}").as_bytes()),
            issued_at,
            expires_at: issued_at + chrono::Duration::minutes(5),
            request_signature: String::new(),
        },
    )
    .await?;
    if status.status != "succeeded" {
        return Err(format!("Agent resolution returned {}", status.status));
    }
    Ok(())
}

fn assert_succeeded(
    status: DeviceOperationStatus,
    expected_operation: Uuid,
    label: &str,
) -> Result<(), String> {
    if status.operation_id != expected_operation || status.status != "succeeded" {
        return Err(format!(
            "{label}: expected operation {expected_operation} succeeded, got {} {}",
            status.operation_id, status.status
        ));
    }
    Ok(())
}

fn expect_error<T>(result: Result<T, String>, expected: &str, label: &str) -> Result<(), String> {
    match result {
        Err(error) if error.contains(expected) => Ok(()),
        Err(error) => Err(format!("{label}: expected {expected}, got {error}")),
        Ok(_) => Err(format!("{label}: request unexpectedly succeeded")),
    }
}

async fn assert_mtu(interface: &str, expected: u64) -> Result<(), String> {
    let output = Command::new("/usr/sbin/ip")
        .args(["-j", "link", "show", "dev", interface])
        .output()
        .map_err(|error| format!("inspect {interface}: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "could not inspect disposable interface {interface}"
        ));
    }
    let value: Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("parse {interface} state: {error}"))?;
    let actual = value
        .as_array()
        .and_then(|items| items.first())
        .and_then(|item| item.get("mtu"))
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("{interface} MTU is missing from iproute2 JSON"))?;
    if actual != expected {
        return Err(format!("{interface} MTU expected {expected}, got {actual}"));
    }
    Ok(())
}

async fn run_netns_ip(arguments: &[&str]) -> Result<(), String> {
    let output = Command::new("/usr/sbin/ip")
        .args(arguments)
        .output()
        .map_err(|error| format!("run disposable-namespace ip command: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "disposable-namespace ip command failed: {}: {}",
            arguments.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(())
}

async fn assert_vlan_membership(
    interface: &str,
    vlan_id: u64,
    expected: Option<(bool, bool)>,
) -> Result<(), String> {
    let output = Command::new("/usr/sbin/bridge")
        .args(["-j", "vlan", "show", "dev", interface])
        .output()
        .map_err(|error| format!("inspect {interface} VLANs: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "could not inspect VLANs on disposable interface {interface}"
        ));
    }
    let rows: Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("parse {interface} VLAN state: {error}"))?;
    let found = rows
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row.get("ifname").and_then(Value::as_str) == Some(interface))
        .flat_map(|row| {
            row.get("vlans")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .find(|entry| {
            entry
                .get("vlan")
                .or_else(|| entry.get("vlan_id"))
                .and_then(Value::as_u64)
                == Some(vlan_id)
        });
    let actual = found.map(|entry| {
        let flags = entry.get("flags").and_then(Value::as_array);
        let tagged = !flags.is_some_and(|flags| {
            flags
                .iter()
                .any(|flag| flag.as_str() == Some("Egress Untagged"))
        });
        let pvid =
            flags.is_some_and(|flags| flags.iter().any(|flag| flag.as_str() == Some("PVID")));
        (tagged, pvid)
    });
    if actual != expected {
        return Err(format!(
            "{interface} VLAN {vlan_id} expected {expected:?}, got {actual:?}"
        ));
    }
    Ok(())
}

async fn assert_bridge_port_master(interface: &str, expected: Option<&str>) -> Result<(), String> {
    let output = Command::new("/usr/sbin/ip")
        .args(["-j", "-d", "link", "show", "dev", interface])
        .output()
        .map_err(|error| format!("inspect Bridge Port {interface}: {error}"))?;
    if !output.status.success() {
        return Err(format!("could not inspect Bridge Port {interface}"));
    }
    let rows: Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("parse Bridge Port {interface}: {error}"))?;
    let mut matching = rows.as_array().into_iter().flatten();
    let row = matching
        .next()
        .ok_or_else(|| format!("Bridge Port {interface} is missing"))?;
    if matching.next().is_some() {
        return Err(format!("Bridge Port {interface} is ambiguous"));
    }
    let actual = row.get("master").and_then(Value::as_str);
    if actual != expected {
        return Err(format!(
            "Bridge Port {interface} expected master {expected:?}, got {actual:?}"
        ));
    }
    Ok(())
}

async fn read_port_vlan_restore_state(interface: &str) -> Result<Value, String> {
    let output = Command::new("/usr/sbin/bridge")
        .args(["-j", "vlan", "show", "dev", interface])
        .output()
        .map_err(|error| format!("inspect Bridge Port VLANs {interface}: {error}"))?;
    if !output.status.success() {
        return Err(format!("could not inspect Bridge Port VLANs {interface}"));
    }
    let rows: Value = serde_json::from_slice(&output.stdout)
        .map_err(|error| format!("parse Bridge Port VLANs {interface}: {error}"))?;
    let mut matching = rows
        .as_array()
        .into_iter()
        .flatten()
        .filter(|row| row.get("ifname").and_then(Value::as_str) == Some(interface));
    let Some(row) = matching.next() else {
        return Ok(json!([]));
    };
    if matching.next().is_some() {
        return Err(format!(
            "Bridge Port VLAN rows for {interface} are ambiguous"
        ));
    }
    let entries = row
        .get("vlans")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("Bridge Port VLAN row for {interface} is incomplete"))?;
    let mut restored = Vec::with_capacity(entries.len());
    for entry in entries {
        let vlan_id = entry
            .get("vlan")
            .or_else(|| entry.get("vlan_id"))
            .and_then(Value::as_u64)
            .ok_or_else(|| format!("Bridge Port VLAN row for {interface} has no VLAN ID"))?;
        let flags = entry.get("flags").and_then(Value::as_array);
        restored.push(json!({
            "vlan_id":vlan_id,
            "tagged":!flags.is_some_and(|flags| flags.iter().any(|flag| flag.as_str() == Some("Egress Untagged"))),
            "pvid":flags.is_some_and(|flags| flags.iter().any(|flag| flag.as_str() == Some("PVID")))
        }));
    }
    restored.sort_by_key(|entry| entry["vlan_id"].as_u64().unwrap_or_default());
    Ok(Value::Array(restored))
}

async fn assert_port_vlan_restore_state(interface: &str, expected: &Value) -> Result<(), String> {
    let actual = read_port_vlan_restore_state(interface).await?;
    if &actual != expected {
        return Err(format!(
            "Bridge Port {interface} VLAN state expected {expected}, got {actual}"
        ));
    }
    Ok(())
}

async fn wait_file(path: &Path, agent: &mut RunningAgent) -> Result<(), String> {
    timeout(WAIT_LIMIT, async {
        loop {
            if path.exists() {
                return true;
            }
            if !agent.is_alive() {
                return false;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| format!("timed out waiting for checkpoint {}", path.display()))?
    .then_some(())
    .ok_or_else(|| {
        format!(
            "Agent exited before checkpoint {}; log: {}",
            path.display(),
            agent.spec.log_path.display()
        )
    })
}

fn set_ip_gate(root: &Path, selector: &str, mode: &str) -> Result<(), String> {
    fs::write(root.join("ip-gate-selector"), selector)
        .map_err(|error| format!("set ip command selector: {error}"))?;
    fs::write(root.join("ip-gate-mode"), mode)
        .map_err(|error| format!("set ip command gate mode: {error}"))?;
    for marker in [
        "ip-command-entered",
        "ip-command-applied",
        "ip-command-release",
    ] {
        let _ = fs::remove_file(root.join(marker));
    }
    Ok(())
}

fn clear_ip_gate(root: &Path) -> Result<(), String> {
    for name in [
        "ip-gate-selector",
        "ip-gate-mode",
        "ip-command-entered",
        "ip-command-applied",
        "ip-command-release",
    ] {
        let _ = fs::remove_file(root.join(name));
    }
    Ok(())
}

fn touch(path: &Path) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| format!("create release file {}: {error}", path.display()))?;
    file.write_all(b"release\n")
        .and_then(|_| file.sync_all())
        .map_err(|error| format!("persist release file {}: {error}", path.display()))
}

fn write_private(path: &Path, bytes: &[u8], mode: u32) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)
        .map_err(|error| format!("create {}: {error}", path.display()))?;
    file.write_all(bytes)
        .and_then(|_| file.sync_all())
        .map_err(|error| format!("write {}: {error}", path.display()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
        .map_err(|error| format!("protect {}: {error}", path.display()))
}

fn ensure_test_namespace() -> Result<(), String> {
    let host = std::env::var("MARRON_DEVICE_AGENT_TEST_HOST_NETNS")
        .map_err(|_| "namespace launcher did not pass the original host namespace ID".to_owned())?;
    let current = fs::read_link("/proc/self/ns/net")
        .map_err(|error| format!("read current namespace identity: {error}"))?
        .to_string_lossy()
        .into_owned();
    if current == host {
        return Err("refusing to run: process is still in the host network namespace".into());
    }
    Ok(())
}

fn ensure_cap_net_admin() -> Result<(), String> {
    let status = fs::read_to_string("/proc/self/status")
        .map_err(|error| format!("read process capabilities: {error}"))?;
    let effective = status
        .lines()
        .find_map(|line| line.strip_prefix("CapEff:"))
        .and_then(|value| u64::from_str_radix(value.trim(), 16).ok())
        .ok_or_else(|| "effective capabilities are unavailable".to_owned())?;
    if effective & (1_u64 << 12) == 0 {
        return Err("Disposable namespace does not have CAP_NET_ADMIN".into());
    }
    Ok(())
}

fn digest_hex(bytes: &[u8]) -> String {
    let value = digest(&SHA256, bytes);
    value
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

const IP_WRAPPER: &str = r##"#!/usr/bin/python3
import os
import subprocess
import sys
import time

root = os.environ["MARRON_DEVICE_AGENT_TEST_GATE_DIR"]
args = sys.argv[1:]
command = " ".join(args)
with open(os.path.join(os.path.dirname(root), "ip-command.log"), "a", encoding="utf-8") as log:
    log.write(command + "\n")
    log.flush()
    os.fsync(log.fileno())

selector_path = os.path.join(os.path.dirname(root), "ip-gate-selector")
mode_path = os.path.join(os.path.dirname(root), "ip-gate-mode")
selector = open(selector_path, encoding="utf-8").read() if os.path.exists(selector_path) else ""
mode = open(mode_path, encoding="utf-8").read() if os.path.exists(mode_path) else ""
gate = bool(selector and selector == command and mode in ("before", "after"))
base = os.path.dirname(root)

def wait_release():
    release = os.path.join(base, "ip-command-release")
    deadline = time.monotonic() + 90
    while not os.path.exists(release):
        if time.monotonic() >= deadline:
            print("test gate timed out", file=sys.stderr)
            sys.exit(124)
        time.sleep(0.02)

if gate:
    marker = "ip-command-entered" if mode == "before" else "ip-command-applied"
    with open(os.path.join(base, marker), "x", encoding="utf-8") as file:
        file.write(command)
        file.flush()
        os.fsync(file.fileno())
    if mode == "before":
        wait_release()

result = subprocess.run(["/usr/sbin/ip", *args], stdin=subprocess.DEVNULL, capture_output=True)
sys.stdout.buffer.write(result.stdout)
sys.stderr.buffer.write(result.stderr)
if result.returncode != 0:
    sys.exit(result.returncode)
if gate and mode == "after":
    wait_release()
"##;
