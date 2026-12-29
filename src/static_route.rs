//! Shared, deliberately narrow contract for IPv4 / IPv6 static route changes.
//!
//! A route operation is an ephemeral Linux runtime change. This module keeps
//! its identity and command shape identical in Core and Device Agent.

use std::net::{IpAddr, Ipv6Addr};

use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(dead_code)]
pub(crate) struct StaticRoutePlan {
    pub action: String,
    pub interface: String,
    pub destination: String,
    pub gateway: String,
    pub metric: u64,
    pub table: u64,
    pub vrf_id: Option<Uuid>,
    pub destination_prefix_id: Uuid,
    pub gateway_prefix_id: Option<Uuid>,
    pub gateway_scope_interface: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StaticRouteCommand {
    pub action: &'static str,
    pub interface: String,
    pub destination: String,
    pub gateway: String,
    pub metric: u32,
    pub table: u32,
    pub gateway_scope_interface: Option<String>,
    pub family: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StaticRouteSnapshot {
    Absent,
    Present,
    Conflict,
}

#[allow(dead_code)]
impl StaticRoutePlan {
    pub(crate) fn parse(value: &Value) -> Result<Self, &'static str> {
        let plan: Self = serde_json::from_value(value.clone())
            .map_err(|_| "desired_state must match the typed static route schema")?;
        let object = value
            .as_object()
            .ok_or("static route desired_state must be an object")?;
        const FIELDS: &[&str] = &[
            "action",
            "interface",
            "destination",
            "gateway",
            "metric",
            "table",
            "vrf_id",
            "destination_prefix_id",
            "gateway_prefix_id",
            "gateway_scope_interface",
        ];
        if object.len() != FIELDS.len() || FIELDS.iter().any(|field| !object.contains_key(*field)) {
            return Err("static route desired_state must contain exactly the supported fields");
        }
        plan.command()?;
        if plan.destination_prefix_id.is_nil() {
            return Err("destination_prefix_id must identify an Inventory Prefix");
        }
        if plan.vrf_id.is_some_and(|value| value.is_nil()) {
            return Err("vrf_id must identify an Inventory VRF or be null");
        }
        if plan.gateway_prefix_id.is_some_and(|value| value.is_nil()) {
            return Err("gateway_prefix_id must identify an Inventory Prefix or be null");
        }
        let command = plan.command()?;
        let link_local_v6 = command.family == 6
            && command
                .gateway
                .parse::<Ipv6Addr>()
                .is_ok_and(is_ipv6_link_local);
        if link_local_v6 == plan.gateway_prefix_id.is_some() {
            return Err("gateway_prefix_id is required except for an IPv6 link-local gateway");
        }
        Ok(plan)
    }

    pub(crate) fn command(&self) -> Result<StaticRouteCommand, &'static str> {
        validate_static_route_command(
            &self.action,
            &self.interface,
            &self.destination,
            &self.gateway,
            self.metric,
            self.table,
            self.gateway_scope_interface.as_deref(),
        )
    }

    pub(crate) fn agent_intent(&self) -> Value {
        let mut intent = json!({
            "action": self.action,
            "interface": self.interface,
            "destination": self.destination,
            "gateway": self.gateway,
            "metric": self.metric,
            "table": self.table,
        });
        if let Some(scope) = &self.gateway_scope_interface {
            intent["gateway_scope_interface"] = json!(scope);
        }
        intent
    }
}

pub(crate) fn validate_static_route_command(
    action: &str,
    interface: &str,
    destination: &str,
    gateway: &str,
    metric: u64,
    table: u64,
    gateway_scope_interface: Option<&str>,
) -> Result<StaticRouteCommand, &'static str> {
    if !matches!(action, "add_static_route" | "remove_static_route") {
        return Err("action must be add_static_route or remove_static_route");
    }
    if !valid_interface_name(interface) {
        return Err("interface must be a valid Linux interface name");
    }
    if metric > u64::from(u32::MAX) {
        return Err("metric must be an unsigned 32-bit integer");
    }
    if !(1..=u64::from(u32::MAX)).contains(&table) {
        return Err("table must be an unsigned nonzero 32-bit integer");
    }
    let (destination_ip, prefix_length) = parse_canonical_prefix(destination)?;
    let gateway_ip = gateway
        .parse::<IpAddr>()
        .map_err(|_| "gateway must be a canonical IPv4 or IPv6 address")?;
    if gateway_ip.to_string() != gateway {
        return Err("gateway must use canonical IP address notation");
    }
    if destination_ip.is_ipv4() != gateway_ip.is_ipv4() {
        return Err("destination and gateway address families must match");
    }
    if invalid_gateway(gateway_ip) {
        return Err("gateway must be a usable unicast address");
    }
    let link_local_v6 = matches!(gateway_ip, IpAddr::V6(address) if is_ipv6_link_local(address));
    match (link_local_v6, gateway_scope_interface) {
        (true, Some(scope)) if scope == interface => {}
        (true, _) => {
            return Err(
                "IPv6 link-local gateways require gateway_scope_interface to equal the output interface",
            );
        }
        (false, None) => {}
        (false, Some(_)) => {
            return Err("gateway_scope_interface is only valid for an IPv6 link-local gateway");
        }
    }
    if destination_ip.is_ipv4() && prefix_length > 32
        || destination_ip.is_ipv6() && prefix_length > 128
    {
        return Err("destination prefix length is outside its address family range");
    }
    let family = if destination_ip.is_ipv4() { 4 } else { 6 };
    Ok(StaticRouteCommand {
        action: if action == "add_static_route" {
            "add_static_route"
        } else {
            "remove_static_route"
        },
        interface: interface.to_owned(),
        destination: destination.to_owned(),
        gateway: gateway.to_owned(),
        metric: metric as u32,
        table: table as u32,
        gateway_scope_interface: gateway_scope_interface.map(str::to_owned),
        family,
    })
}

pub(crate) fn validate_agent_intent(value: &Value) -> Result<StaticRouteCommand, &'static str> {
    let object = value
        .as_object()
        .ok_or("Device Agent static route intent must be an object")?;
    let allowed = [
        "action",
        "interface",
        "destination",
        "gateway",
        "metric",
        "table",
        "gateway_scope_interface",
    ];
    if object.keys().any(|key| !allowed.contains(&key.as_str()))
        || [
            "action",
            "interface",
            "destination",
            "gateway",
            "metric",
            "table",
        ]
        .iter()
        .any(|key| !object.contains_key(*key))
    {
        return Err("Device Agent static route intent contains missing or unsupported fields");
    }
    let action = object
        .get("action")
        .and_then(Value::as_str)
        .ok_or("action is required")?;
    let interface = object
        .get("interface")
        .and_then(Value::as_str)
        .ok_or("interface is required")?;
    let destination = object
        .get("destination")
        .and_then(Value::as_str)
        .ok_or("destination is required")?;
    let gateway = object
        .get("gateway")
        .and_then(Value::as_str)
        .ok_or("gateway is required")?;
    let metric = object
        .get("metric")
        .and_then(Value::as_u64)
        .ok_or("metric must be an unsigned integer")?;
    let table = object
        .get("table")
        .and_then(Value::as_u64)
        .ok_or("table must be an unsigned integer")?;
    let scope = object
        .get("gateway_scope_interface")
        .map(|value| {
            value
                .as_str()
                .ok_or("gateway_scope_interface must be a string")
        })
        .transpose()?;
    validate_static_route_command(
        action,
        interface,
        destination,
        gateway,
        metric,
        table,
        scope,
    )
}

pub(crate) fn static_route_argv(command: &StaticRouteCommand) -> Vec<String> {
    vec![
        "ip".into(),
        if command.family == 4 { "-4" } else { "-6" }.into(),
        "route".into(),
        if command.action == "add_static_route" {
            "add".into()
        } else {
            "del".into()
        },
        command.destination.clone(),
        "via".into(),
        command.gateway.clone(),
        "dev".into(),
        command.interface.clone(),
        "metric".into(),
        command.metric.to_string(),
        "table".into(),
        command.table.to_string(),
        "proto".into(),
        "static".into(),
    ]
}

pub(crate) fn classify_route_snapshot(
    routes: &Value,
    command: &StaticRouteCommand,
    table_is_filtered: bool,
) -> StaticRouteSnapshot {
    let Some(rows) = routes.as_array() else {
        return StaticRouteSnapshot::Conflict;
    };
    let mut exact_count = 0usize;
    let mut conflicting_preference = false;
    for row in rows {
        let Some(destination) = row.get("dst").and_then(Value::as_str) else {
            return StaticRouteSnapshot::Conflict;
        };
        let normalized_destination = if destination == "default" {
            if command.family == 4 {
                "0.0.0.0/0".to_owned()
            } else {
                "::/0".to_owned()
            }
        } else {
            destination.to_owned()
        };
        let Ok((parsed_destination, prefix)) = parse_canonical_prefix(&normalized_destination)
        else {
            return StaticRouteSnapshot::Conflict;
        };
        if parsed_destination.is_ipv4() != (command.family == 4)
            || normalized_destination != command.destination
            || prefix > if command.family == 4 { 32 } else { 128 }
        {
            continue;
        }
        let table_matches = match row.get("table") {
            None if table_is_filtered => true,
            None => return StaticRouteSnapshot::Conflict,
            Some(value) => parse_table(value) == Some(command.table),
        };
        if !table_matches {
            continue;
        }
        let metric = match row.get("metric") {
            None => 0,
            Some(value) => match value.as_u64().and_then(|value| u32::try_from(value).ok()) {
                Some(value) => value,
                None => return StaticRouteSnapshot::Conflict,
            },
        };
        if metric != command.metric {
            continue;
        }
        let gateway_matches = row
            .get("gateway")
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<IpAddr>().ok())
            .is_some_and(|value| value.to_string() == command.gateway);
        let supported_attributes = row.as_object().is_some_and(|fields| {
            const SUPPORTED: &[&str] = &[
                "dst", "gateway", "dev", "protocol", "metric", "table", "type", "flags", "scope",
                "pref",
            ];
            fields.keys().all(|key| SUPPORTED.contains(&key.as_str()))
                && fields
                    .get("flags")
                    .is_none_or(|flags| flags.as_array().is_some_and(Vec::is_empty))
                && fields
                    .get("scope")
                    .is_none_or(|scope| scope.as_str() == Some("global"))
                && fields
                    .get("pref")
                    .is_none_or(|preference| preference.as_str() == Some("medium"))
        });
        let exact = gateway_matches
            && row.get("dev").and_then(Value::as_str) == Some(command.interface.as_str())
            && row.get("protocol").and_then(Value::as_str) == Some("static")
            && supported_attributes
            && row
                .get("type")
                .and_then(Value::as_str)
                .is_none_or(|route_type| route_type == "unicast")
            && row.get("nexthops").is_none();
        if exact {
            exact_count += 1;
        } else {
            conflicting_preference = true;
        }
    }
    if conflicting_preference || exact_count > 1 {
        StaticRouteSnapshot::Conflict
    } else if exact_count == 1 {
        StaticRouteSnapshot::Present
    } else {
        StaticRouteSnapshot::Absent
    }
}

#[allow(dead_code)]
pub(crate) fn inverse_route_intent(command: &StaticRouteCommand) -> Value {
    let action = if command.action == "add_static_route" {
        "remove_static_route"
    } else {
        "add_static_route"
    };
    let mut intent = json!({
        "action": action,
        "interface": command.interface,
        "destination": command.destination,
        "gateway": command.gateway,
        "metric": command.metric,
        "table": command.table,
    });
    if let Some(scope) = &command.gateway_scope_interface {
        intent["gateway_scope_interface"] = json!(scope);
    }
    intent
}

fn parse_table(value: &Value) -> Option<u32> {
    value
        .as_u64()
        .and_then(|value| u32::try_from(value).ok())
        .or_else(|| match value.as_str()? {
            "default" => Some(253),
            "main" => Some(254),
            "local" => Some(255),
            numeric => numeric.parse::<u32>().ok(),
        })
}

fn parse_canonical_prefix(value: &str) -> Result<(IpAddr, u8), &'static str> {
    let (address, prefix) = value
        .split_once('/')
        .ok_or("destination must be a canonical network prefix")?;
    let address = address
        .parse::<IpAddr>()
        .map_err(|_| "destination must be a canonical IPv4 or IPv6 network prefix")?;
    let prefix = prefix
        .parse::<u8>()
        .map_err(|_| "destination prefix length is invalid")?;
    let max = if address.is_ipv4() { 32 } else { 128 };
    if prefix > max || address.to_string() != value.split('/').next().unwrap_or_default() {
        return Err("destination must use canonical address and prefix notation");
    }
    let canonical = match address {
        IpAddr::V4(ip) => {
            let raw = u32::from(ip);
            let mask = if prefix == 0 {
                0
            } else {
                u32::MAX << (32 - prefix)
            };
            raw & mask == raw
        }
        IpAddr::V6(ip) => {
            let raw = u128::from(ip);
            let mask = if prefix == 0 {
                0
            } else {
                u128::MAX << (128 - prefix)
            };
            raw & mask == raw
        }
    };
    if !canonical || format!("{address}/{prefix}") != value {
        return Err("destination must identify the canonical network address");
    }
    Ok((address, prefix))
}

fn invalid_gateway(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(ip) => {
            ip.is_unspecified()
                || ip.is_loopback()
                || ip.is_multicast()
                || ip.is_broadcast()
                || ip.octets()[0] == 0
                || ip.octets()[0] >= 240
        }
        IpAddr::V6(ip) => ip.is_unspecified() || ip.is_loopback() || ip.is_multicast(),
    }
}

fn is_ipv6_link_local(address: Ipv6Addr) -> bool {
    address.segments()[0] & 0xffc0 == 0xfe80
}

fn valid_interface_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 15
        && value != "."
        && value != ".."
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{
        StaticRoutePlan, StaticRouteSnapshot, classify_route_snapshot, inverse_route_intent,
        static_route_argv, validate_agent_intent,
    };

    fn v4_plan(action: &str) -> serde_json::Value {
        json!({
            "action":action,
            "interface":"eth0",
            "destination":"192.0.2.0/24",
            "gateway":"192.0.2.1",
            "metric":100,
            "table":254,
            "vrf_id":null,
            "destination_prefix_id":"00000000-0000-0000-0000-000000000001",
            "gateway_prefix_id":"00000000-0000-0000-0000-000000000002",
            "gateway_scope_interface":null
        })
    }

    fn v6_plan(action: &str) -> serde_json::Value {
        json!({
            "action":action,
            "interface":"eth0",
            "destination":"2001:db8:10::/64",
            "gateway":"2001:db8:ffff::1",
            "metric":20,
            "table":254,
            "vrf_id":null,
            "destination_prefix_id":"00000000-0000-0000-0000-000000000011",
            "gateway_prefix_id":"00000000-0000-0000-0000-000000000012",
            "gateway_scope_interface":null
        })
    }

    #[test]
    fn plan_schema_rejects_unsupported_or_noncanonical_attributes() {
        let valid = StaticRoutePlan::parse(&v4_plan("add_static_route")).unwrap();
        assert_eq!(valid.command().unwrap().family, 4);
        for invalid in [
            json!({"action":"add_static_route","interface":"eth0","destination":"192.0.2.1/24","gateway":"192.0.2.2","metric":1,"table":254,"vrf_id":null,"destination_prefix_id":"00000000-0000-0000-0000-000000000001","gateway_prefix_id":null,"gateway_scope_interface":null}),
            json!({"action":"add_static_route","interface":"eth0;id","destination":"192.0.2.0/24","gateway":"192.0.2.1","metric":1,"table":254,"vrf_id":null,"destination_prefix_id":"00000000-0000-0000-0000-000000000001","gateway_prefix_id":null,"gateway_scope_interface":null}),
            json!({"action":"add_static_route","interface":"eth0","destination":"192.0.2.0/24","gateway":"2001:db8::1","metric":1,"table":254,"vrf_id":null,"destination_prefix_id":"00000000-0000-0000-0000-000000000001","gateway_prefix_id":null,"gateway_scope_interface":null}),
            json!({"action":"add_static_route","interface":"eth0","destination":"192.0.2.0/24","gateway":"192.0.2.1","metric":1,"table":0,"vrf_id":null,"destination_prefix_id":"00000000-0000-0000-0000-000000000001","gateway_prefix_id":null,"gateway_scope_interface":null}),
        ] {
            assert!(StaticRoutePlan::parse(&invalid).is_err(), "{invalid}");
        }
        let mut extra = v4_plan("add_static_route");
        extra["command"] = json!("ip route");
        assert!(StaticRoutePlan::parse(&extra).is_err());
    }

    #[test]
    fn ipv6_link_local_gateway_must_name_the_output_interface() {
        let intent = json!({
            "action":"add_static_route",
            "interface":"eth0",
            "destination":"2001:db8:10::/64",
            "gateway":"fe80::1",
            "metric":10,
            "table":254,
            "gateway_scope_interface":"eth0"
        });
        let command = validate_agent_intent(&intent).unwrap();
        assert_eq!(command.family, 6);
        for scope in [None, Some("eth1"), Some("")] {
            let mut invalid = intent.clone();
            invalid["gateway_scope_interface"] = scope.map_or(Value::Null, |v| json!(v));
            if scope.is_none() {
                invalid
                    .as_object_mut()
                    .unwrap()
                    .remove("gateway_scope_interface");
            }
            assert!(validate_agent_intent(&invalid).is_err());
        }

        let core_plan = json!({
            "action":"add_static_route",
            "interface":"eth0",
            "destination":"2001:db8:10::/64",
            "gateway":"fe80::1",
            "metric":10,
            "table":254,
            "vrf_id":null,
            "destination_prefix_id":"00000000-0000-0000-0000-000000000021",
            "gateway_prefix_id":null,
            "gateway_scope_interface":"eth0"
        });
        assert!(StaticRoutePlan::parse(&core_plan).is_ok());
        let mut mismatched_plan = core_plan;
        mismatched_plan["gateway_scope_interface"] = json!("eth1");
        assert!(StaticRoutePlan::parse(&mismatched_plan).is_err());
    }

    #[test]
    fn ipv6_unicast_routes_have_fixed_commands_and_reject_duplicates() {
        let add = StaticRoutePlan::parse(&v6_plan("add_static_route")).unwrap();
        let command = add.command().unwrap();
        assert_eq!(command.family, 6);
        assert_eq!(
            static_route_argv(&command),
            [
                "ip",
                "-6",
                "route",
                "add",
                "2001:db8:10::/64",
                "via",
                "2001:db8:ffff::1",
                "dev",
                "eth0",
                "metric",
                "20",
                "table",
                "254",
                "proto",
                "static"
            ]
        );
        let route = json!([{
            "dst":"2001:db8:10::/64","gateway":"2001:db8:ffff::1","dev":"eth0",
            "protocol":"static","metric":20,"table":254,"type":"unicast","pref":"medium"
        }]);
        assert_eq!(
            classify_route_snapshot(&route, &command, true),
            StaticRouteSnapshot::Present
        );
        let remove = StaticRoutePlan::parse(&v6_plan("remove_static_route")).unwrap();
        assert_eq!(remove.command().unwrap().action, "remove_static_route");
        assert_eq!(
            classify_route_snapshot(&json!([route[0].clone(), route[0].clone()]), &command, true),
            StaticRouteSnapshot::Conflict
        );
        let different_gateway = json!([{
            "dst":"2001:db8:10::/64","gateway":"2001:db8:ffff::2","dev":"eth0",
            "protocol":"static","metric":20,"table":254,"type":"unicast"
        }]);
        assert_eq!(
            classify_route_snapshot(&different_gateway, &command, true),
            StaticRouteSnapshot::Conflict
        );
        let unsupported_attribute = json!([{
            "dst":"2001:db8:10::/64","gateway":"2001:db8:ffff::1","dev":"eth0",
            "protocol":"static","metric":20,"table":254,"type":"unicast","mtu":1400
        }]);
        assert_eq!(
            classify_route_snapshot(&unsupported_attribute, &command, true),
            StaticRouteSnapshot::Conflict
        );
        let unsupported_preference = json!([{
            "dst":"2001:db8:10::/64","gateway":"2001:db8:ffff::1","dev":"eth0",
            "protocol":"static","metric":20,"table":254,"type":"unicast","pref":"high"
        }]);
        assert_eq!(
            classify_route_snapshot(&unsupported_preference, &command, true),
            StaticRouteSnapshot::Conflict
        );
        assert_eq!(
            classify_route_snapshot(&json!([{"gateway":"2001:db8:ffff::1"}]), &command, true),
            StaticRouteSnapshot::Conflict
        );
    }

    #[test]
    fn commands_are_fixed_and_route_snapshot_conflicts_are_explicit() {
        let command = StaticRoutePlan::parse(&v4_plan("add_static_route"))
            .unwrap()
            .command()
            .unwrap();
        assert_eq!(
            static_route_argv(&command),
            [
                "ip",
                "-4",
                "route",
                "add",
                "192.0.2.0/24",
                "via",
                "192.0.2.1",
                "dev",
                "eth0",
                "metric",
                "100",
                "table",
                "254",
                "proto",
                "static"
            ]
        );
        let absent = json!([]);
        assert_eq!(
            classify_route_snapshot(&absent, &command, false),
            StaticRouteSnapshot::Absent
        );
        let route = json!([{
            "dst":"192.0.2.0/24","gateway":"192.0.2.1","dev":"eth0",
            "protocol":"static","metric":100,"table":254,"type":"unicast"
        }]);
        assert_eq!(
            classify_route_snapshot(&route, &command, false),
            StaticRouteSnapshot::Present
        );
        assert_eq!(
            classify_route_snapshot(&route, &command, false),
            StaticRouteSnapshot::Present
        );
        let conflict = json!([{
            "dst":"192.0.2.0/24","gateway":"192.0.2.254","dev":"eth0",
            "protocol":"static","metric":100,"table":254
        }]);
        assert_eq!(
            classify_route_snapshot(&conflict, &command, false),
            StaticRouteSnapshot::Conflict
        );
        let inverse = inverse_route_intent(&command);
        assert_eq!(inverse["action"], "remove_static_route");
        assert_eq!(inverse["destination"], "192.0.2.0/24");
    }
}
