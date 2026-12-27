//! Typed IPv4 and IPv6 interface address identity used by IPAM projection and
//! Desired State reconciliation.

use std::net::IpAddr;

use sea_orm::{ConnectionTrait, DatabaseBackend, FromQueryResult, Statement};
use serde_json::Value;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AddressDesiredState {
    Static,
    Absent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AddressObservedState {
    Static,
    Absent,
    Dynamic,
    Ambiguous,
    Unmanaged,
}

impl AddressDesiredState {
    pub(crate) fn from_value(value: &Value) -> Option<Self> {
        match value.as_str()? {
            "static" => Some(Self::Static),
            "absent" => Some(Self::Absent),
            _ => None,
        }
    }
}

impl AddressObservedState {
    pub(crate) fn from_value(value: &Value) -> Option<Self> {
        match value.as_str()? {
            "static" => Some(Self::Static),
            "absent" => Some(Self::Absent),
            "dynamic" => Some(Self::Dynamic),
            "ambiguous" => Some(Self::Ambiguous),
            "unmanaged" => Some(Self::Unmanaged),
            _ => None,
        }
    }
}

/// Parse an address-keyed Desired State JSON Pointer. The slash in a CIDR
/// key is represented by JSON Pointer's `~1` escape.
pub(crate) fn cidr_from_desired_state_path(path: &str) -> Option<String> {
    let encoded = path.strip_prefix("/network/addresses/")?;
    if encoded.is_empty() || encoded.contains('/') {
        return None;
    }
    let decoded = encoded.replace("~1", "/").replace("~0", "~");
    if decoded.contains('~') {
        return None;
    }
    canonical_unicast_cidr(&decoded)
}

pub(crate) fn canonical_unicast_cidr(value: &str) -> Option<String> {
    let (host, prefix) = value.split_once('/')?;
    let address = host.parse::<IpAddr>().ok()?;
    let prefix = prefix.parse::<u8>().ok()?;
    let maximum = if address.is_ipv4() { 32 } else { 128 };
    if prefix > maximum {
        return None;
    }
    let unusable = match address {
        IpAddr::V4(address) => {
            let raw = u32::from(address);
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
            address.is_unspecified()
                || address.is_loopback()
                || address.is_multicast()
                || address.is_broadcast()
                || address.octets()[0] == 0
                || address.octets()[0] >= 240
                || endpoints
        }
        IpAddr::V6(address) => {
            let segments = address.segments();
            let mapped_or_compatible = segments[..5].iter().all(|segment| *segment == 0)
                && matches!(segments[5], 0 | 0xffff);
            address.is_unspecified()
                || address.is_loopback()
                || address.is_multicast()
                || (segments[0] & 0xffc0) == 0xfec0
                || mapped_or_compatible
        }
    };
    if unusable {
        return None;
    }
    let canonical = format!("{address}/{prefix}");
    (canonical == value).then_some(canonical)
}

pub(crate) fn json_pointer_for_cidr(cidr: &str) -> String {
    format!(
        "/network/addresses/{}",
        cidr.replace('~', "~0").replace('/', "~1")
    )
}

pub(crate) fn resolve_interface_address_state(
    normalized_observation: &Value,
    interface_name: &str,
    cidr: &str,
) -> Result<(AddressObservedState, String), &'static str> {
    let interfaces = normalized_observation
        .get("interfaces")
        .and_then(Value::as_array)
        .ok_or("normalized Observation has no interfaces array")?;
    let mut matches = interfaces
        .iter()
        .filter(|item| item.get("name").and_then(Value::as_str) == Some(interface_name));
    if matches.next().is_none() || matches.next().is_some() {
        return Err("authorized Interface is missing or ambiguous in Observation");
    }
    let pointer = json_pointer_for_cidr(cidr);
    let state = normalized_observation
        .pointer(&pointer)
        .and_then(AddressObservedState::from_value)
        .ok_or("Observation has no typed state for the IPAM-assigned address")?;
    let records = normalized_observation
        .get("addresses")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| item.get("ifname").and_then(Value::as_str) == Some(interface_name))
        .flat_map(|item| {
            item.get("addr_info")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .filter(|item| crate::adapters::address_record_matches(item, cidr))
        .collect::<Vec<_>>();
    match state {
        AddressObservedState::Static if records.len() == 1 => {
            crate::adapters::validate_static_address_record(records[0])
                .map_err(|_| "observed address is dynamic or transient")?;
        }
        AddressObservedState::Absent if records.is_empty() => {}
        AddressObservedState::Dynamic if records.len() == 1 => {
            if crate::adapters::validate_static_address_record(records[0]).is_ok() {
                return Err("Observation marks a static address as dynamic");
            }
        }
        AddressObservedState::Ambiguous if records.len() > 1 => {}
        AddressObservedState::Unmanaged if records.len() == 1 => {
            if crate::adapters::validate_static_address_record(records[0]).is_ok() {
                return Err("Observation marks a stable address as unmanaged");
            }
        }
        _ => {
            return Err(
                "IPAM address state does not match the interface's raw address observation",
            );
        }
    }
    Ok((state, pointer))
}

/// Return the address records observed on one authorized Interface.
pub(crate) fn observed_interface_address_records<'a>(
    normalized_observation: &'a Value,
    interface_name: &str,
) -> Vec<&'a Value> {
    normalized_observation
        .get("addresses")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| item.get("ifname").and_then(Value::as_str) == Some(interface_name))
        .flat_map(|item| {
            item.get("addr_info")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ManagedIpamAssignment {
    pub(crate) cidr: String,
    pub(crate) linux_scope: String,
    pub(crate) address_scope: String,
}

#[derive(FromQueryResult)]
struct IpamAssignmentRow {
    host_address: String,
    prefix_length: i32,
    address_scope: String,
    address_type: String,
    address_management_state: String,
    assignment_management_state: String,
    prefix_management_state: String,
    vrf_matches: bool,
    prefix_vrf_matches: bool,
    prefix_l2_matches: bool,
    interface_l2_member: bool,
    address_in_prefix: bool,
    assignment_scope_count: i64,
    interface_assignment_count: i64,
}

/// Resolve an explicitly allocated, fully managed unicast address for the
/// selected Interface. This is read-only and never creates an IPAM assignment.
pub(crate) async fn resolve_managed_ipam_assignment(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
    interface_id: Uuid,
    cidr: &str,
) -> Result<ManagedIpamAssignment, &'static str> {
    let canonical = canonical_unicast_cidr(cidr).ok_or("address CIDR is invalid or non-unicast")?;
    if canonical != cidr {
        return Err("address CIDR is not canonical");
    }
    let rows = db
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            "SELECT host(address.address) AS host_address, \
                    masklen(prefix.prefix)::integer AS prefix_length, \
                    address.scope AS address_scope, address.address_type, \
                    address.management_state AS address_management_state, \
                    assignment.management_state AS assignment_management_state, \
                    prefix.management_state AS prefix_management_state, \
                    interface.vrf_id IS NOT DISTINCT FROM assignment.vrf_id AS vrf_matches, \
                    prefix.vrf_id IS NOT DISTINCT FROM assignment.vrf_id AS prefix_vrf_matches, \
                    (prefix.l2_domain_id IS NULL OR prefix.l2_domain_id=assignment.l2_domain_id) AS prefix_l2_matches, \
                    EXISTS (SELECT 1 FROM interface_l2_domain_memberships membership \
                            WHERE membership.tenant_id=assignment.tenant_id \
                              AND membership.interface_id=assignment.interface_id \
                              AND membership.l2_domain_id=assignment.l2_domain_id) AS interface_l2_member, \
                    address.address <<= prefix.prefix AS address_in_prefix, \
                    (SELECT count(*)::bigint FROM ip_assignments scoped \
                     WHERE scoped.tenant_id=assignment.tenant_id \
                       AND scoped.ip_address_id=assignment.ip_address_id \
                       AND scoped.l2_domain_id=assignment.l2_domain_id \
                       AND scoped.vrf_id IS NOT DISTINCT FROM assignment.vrf_id) AS assignment_scope_count, \
                    count(*) OVER ()::bigint AS interface_assignment_count \
             FROM ip_assignments assignment \
             JOIN ip_addresses address ON address.tenant_id=assignment.tenant_id AND address.id=assignment.ip_address_id \
             JOIN ip_prefixes prefix ON prefix.tenant_id=assignment.tenant_id AND prefix.id=assignment.prefix_id \
             JOIN interfaces interface ON interface.tenant_id=assignment.tenant_id AND interface.id=assignment.interface_id \
             WHERE assignment.tenant_id=$1 AND interface.resource_id=$2 AND interface.id=$3 \
               AND address.address=split_part($4,'/',1)::inet \
               AND family(address.address)=family(split_part($4,'/',1)::inet) \
               AND masklen(prefix.prefix)=split_part($4,'/',2)::integer \
             ORDER BY assignment.id LIMIT 2",
            vec![
                tenant_id.into(),
                resource_id.into(),
                interface_id.into(),
                cidr.to_owned().into(),
            ],
        ))
        .await
        .map_err(|_| "IPAM assignment validation query failed")?
        .iter()
        .map(|row| IpamAssignmentRow::from_query_result(row, ""))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "IPAM assignment validation result is invalid")?;
    let [row] = rows.as_slice() else {
        return Err(
            "exactly one IPAM assignment with a managed Prefix is required on the selected Interface",
        );
    };
    let address = row
        .host_address
        .parse::<IpAddr>()
        .map_err(|_| "IPAM returned an invalid host address")?;
    let maximum_prefix = if address.is_ipv4() { 32 } else { 128 };
    if row.prefix_length < 0 || row.prefix_length > maximum_prefix {
        return Err("IPAM Prefix has an invalid address family or prefix length");
    }
    let ipam_cidr = format!("{address}/{}", row.prefix_length);
    if ipam_cidr != cidr
        || row.address_type != "unicast"
        || row.address_management_state != "managed"
        || row.assignment_management_state != "managed"
        || row.prefix_management_state != "managed"
        || !row.vrf_matches
        || !row.prefix_vrf_matches
        || !row.prefix_l2_matches
        || !row.interface_l2_member
        || !row.address_in_prefix
        || row.assignment_scope_count != 1
        || row.interface_assignment_count != 1
    {
        return Err(
            "IPAM Assignment, Address, Prefix, VRF, L2Domain, or management state is inconsistent",
        );
    }
    let linux_scope = match row.address_scope.as_str() {
        "link_local" => "link",
        "global" | "private" | "unique_local" => "global",
        _ => return Err("IPAM address scope is unsupported for interface mutation"),
    };
    Ok(ManagedIpamAssignment {
        cidr: ipam_cidr,
        linux_scope: linux_scope.into(),
        address_scope: row.address_scope.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::{
        AddressDesiredState, AddressObservedState, canonical_unicast_cidr,
        cidr_from_desired_state_path, json_pointer_for_cidr, resolve_interface_address_state,
    };
    use crate::device_agent::ipv4_primary_removal_would_drop_secondaries;
    use serde_json::json;

    #[test]
    fn parses_canonical_ipv4_and_ipv6_json_pointer_keys() {
        for cidr in ["192.0.2.10/24", "2001:db8::10/64", "fe80::1234/64"] {
            let path = json_pointer_for_cidr(cidr);
            assert_eq!(cidr_from_desired_state_path(&path).as_deref(), Some(cidr));
        }
    }

    #[test]
    fn rejects_noncanonical_or_non_unicast_address_identities() {
        for cidr in [
            "192.0.2.0/24",
            "192.0.2.255/24",
            "255.255.255.255/32",
            "127.0.0.1/8",
            "0.0.0.0/0",
            "0.0.0.1/32",
            "240.0.0.1/32",
            "224.0.0.1/24",
            "::/0",
            "::1/128",
            "ff02::1/64",
            "fec0::1/64",
            "::192.0.2.1/128",
            "::ffff:192.0.2.1/128",
            "192.0.2.10/33",
            "2001:0DB8::10/64",
            "2001:db8::10%eth0/64",
        ] {
            assert_eq!(canonical_unicast_cidr(cidr), None, "{cidr}");
        }
    }

    #[test]
    fn desired_and_observed_address_states_are_typed_and_bounded() {
        assert_eq!(
            AddressDesiredState::from_value(&json!("static")),
            Some(AddressDesiredState::Static)
        );
        assert_eq!(
            AddressDesiredState::from_value(&json!("absent")),
            Some(AddressDesiredState::Absent)
        );
        assert_eq!(AddressDesiredState::from_value(&json!(true)), None);
        assert_eq!(
            AddressObservedState::from_value(&json!("dynamic")),
            Some(AddressObservedState::Dynamic)
        );
        assert_eq!(
            AddressObservedState::from_value(&json!("ambiguous")),
            Some(AddressObservedState::Ambiguous)
        );
    }

    #[test]
    fn observation_address_state_is_scoped_to_one_interface() {
        let observation = json!({
            "interfaces":[{"name":"eth0"},{"name":"eth1"}],
            "addresses":[
                {"ifname":"eth0","addr_info":[{"local":"fe80::10","prefixlen":64,"scope":"link","protocol":"static","valid_life_time":"forever","preferred_life_time":"forever"}]},
                {"ifname":"eth1","addr_info":[{"local":"fe80::10","prefixlen":64,"scope":"link","protocol":"static","valid_life_time":"forever","preferred_life_time":"forever"}]}
            ],
            "network":{"addresses":{"fe80::10/64":"static","2001:db8::10/64":"absent"}}
        });
        assert_eq!(
            resolve_interface_address_state(&observation, "eth0", "fe80::10/64")
                .unwrap()
                .0,
            AddressObservedState::Static
        );
        assert_eq!(
            resolve_interface_address_state(&observation, "eth0", "2001:db8::10/64")
                .unwrap()
                .0,
            AddressObservedState::Absent
        );
        assert_eq!(
            resolve_interface_address_state(&observation, "eth0", "fe80::10/64")
                .unwrap()
                .1,
            "/network/addresses/fe80::10~164"
        );

        let duplicate_interface = json!({
            "interfaces":[{"name":"eth0"},{"name":"eth0"}],
            "network":{"addresses":{"2001:db8::10/64":"absent"}},
            "addresses":[]
        });
        assert!(
            resolve_interface_address_state(&duplicate_interface, "eth0", "2001:db8::10/64")
                .is_err()
        );
    }

    #[test]
    fn ipv4_address_primary_removal_is_blocked_when_linux_would_drop_secondaries() {
        let primary = json!({"local":"192.0.2.10","prefixlen":24,"scope":"global"});
        let secondary =
            json!({"local":"192.0.2.11","prefixlen":24,"scope":"global","secondary":true});
        let other_subnet =
            json!({"local":"192.0.3.11","prefixlen":24,"scope":"global","secondary":true});
        let different_prefix =
            json!({"local":"192.0.2.130","prefixlen":25,"scope":"global","secondary":true});

        assert!(ipv4_primary_removal_would_drop_secondaries(
            &primary,
            &[&primary, &secondary]
        ));
        assert!(!ipv4_primary_removal_would_drop_secondaries(
            &secondary,
            &[&primary, &secondary]
        ));
        assert!(!ipv4_primary_removal_would_drop_secondaries(
            &primary,
            &[&primary, &other_subnet, &different_prefix]
        ));
    }
}
