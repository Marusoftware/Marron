//! Tenant-scoped IPv4 / IPv6 address management.
//!
//! Network identity is owned by the network module. IPAM stores references to
//! its Interface, L2Domain, and VRF identifiers and keeps assignment scope
//! explicit in every write.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DbErr, ExecResult, FromQueryResult, RuntimeErr, Statement, Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const MAX_LIST_LIMIT: u64 = 500;

use crate::serde_helpers::deserialize_nullable_field;

#[derive(Debug)]
pub enum IpamError {
    Invalid(&'static str),
    NotFound,
    Conflict(&'static str),
    Database(DbErr),
}

impl From<DbErr> for IpamError {
    fn from(error: DbErr) -> Self {
        let code = match &error {
            DbErr::Exec(RuntimeErr::SqlxError(error))
            | DbErr::Query(RuntimeErr::SqlxError(error)) => error
                .as_database_error()
                .and_then(|database_error| database_error.code()),
            _ => None,
        };
        match code.as_deref() {
            Some("23505") => Self::Conflict("an IPAM record with the same identity already exists"),
            Some("23514") => Self::Conflict(
                "the requested IPAM operation violates an address or scope constraint",
            ),
            Some("23503") => Self::NotFound,
            _ => Self::Database(error),
        }
    }
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct Prefix {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub prefix: String,
    pub family: i32,
    pub l2_domain_id: Option<Uuid>,
    #[serde(rename = "vrf_domain_id")]
    pub vrf_id: Option<Uuid>,
    pub description: Option<String>,
    pub management_state: String,
    pub total_addresses: String,
    pub allocated_addresses: String,
    pub available_addresses: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatePrefix {
    pub prefix: String,
    pub l2_domain_id: Option<Uuid>,
    #[serde(rename = "vrf_domain_id", alias = "vrf_id")]
    pub vrf_id: Option<Uuid>,
    pub description: Option<String>,
    pub management_state: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdatePrefix {
    pub prefix: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub l2_domain_id: Option<Option<Uuid>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    #[serde(rename = "vrf_domain_id", alias = "vrf_id")]
    pub vrf_id: Option<Option<Uuid>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
    pub management_state: Option<String>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct IpAddress {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub address: String,
    pub family: i32,
    pub address_type: String,
    pub scope: String,
    pub description: Option<String>,
    pub management_state: String,
    pub assignment_count: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateIpAddress {
    pub address: String,
    pub description: Option<String>,
    pub management_state: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateIpAddress {
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
    pub management_state: Option<String>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct IpAssignment {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub interface_id: Uuid,
    pub interface_name: String,
    pub resource_id: Uuid,
    pub resource_name: String,
    pub ip_address_id: Uuid,
    pub address: String,
    pub family: i32,
    pub scope: String,
    pub l2_domain_id: Uuid,
    pub l2_domain_name: String,
    #[serde(rename = "vrf_domain_id")]
    pub vrf_id: Option<Uuid>,
    pub vrf_name: Option<String>,
    pub prefix_id: Option<Uuid>,
    pub prefix: Option<String>,
    pub assignment_type: String,
    pub management_state: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateIpAssignment {
    pub interface_id: Uuid,
    pub address: String,
    pub l2_domain_id: Uuid,
    #[serde(rename = "vrf_domain_id", alias = "vrf_id")]
    pub vrf_id: Option<Uuid>,
    pub prefix_id: Option<Uuid>,
    pub assignment_type: Option<String>,
    pub management_state: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateIpAssignment {
    pub l2_domain_id: Option<Uuid>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    #[serde(rename = "vrf_domain_id", alias = "vrf_id")]
    pub vrf_id: Option<Option<Uuid>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub prefix_id: Option<Option<Uuid>>,
    pub assignment_type: Option<String>,
    pub management_state: Option<String>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct PrefixUsage {
    pub prefix_id: Uuid,
    pub prefix: String,
    pub family: i32,
    pub total_addresses: String,
    pub allocated_addresses: String,
    pub available_addresses: String,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct SearchResult {
    pub kind: String,
    pub id: Uuid,
    pub value: String,
    pub family: i32,
    pub description: Option<String>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct SpecialGroup {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: String,
    pub addresses: serde_json::Value,
    pub l2_domain_id: Uuid,
    pub l2_domain_name: String,
    #[serde(rename = "vrf_domain_id")]
    pub vrf_id: Option<Uuid>,
    pub vrf_name: Option<String>,
    pub virtual_router_id: Option<i32>,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSpecialGroup {
    pub name: String,
    pub address: String,
    pub l2_domain_id: Uuid,
    #[serde(rename = "vrf_domain_id", alias = "vrf_id")]
    pub vrf_id: Option<Uuid>,
    pub virtual_router_id: Option<i32>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSpecialGroupAddress {
    pub address: String,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct SpecialGroupMember {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub group_id: Uuid,
    pub interface_id: Uuid,
    pub interface_name: String,
    pub resource_id: Uuid,
    pub resource_name: String,
    pub priority: Option<i32>,
    pub preempt: Option<bool>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSpecialGroupMember {
    pub interface_id: Uuid,
    pub priority: Option<i32>,
    pub preempt: Option<bool>,
}

#[derive(Clone, Copy, Debug)]
pub enum SpecialGroupKind {
    Vrrp,
    Anycast,
    Multicast,
}

impl SpecialGroupKind {
    fn group_table(self) -> &'static str {
        match self {
            Self::Vrrp => "vrrp_groups",
            Self::Anycast => "anycast_groups",
            Self::Multicast => "multicast_groups",
        }
    }

    fn member_table(self) -> &'static str {
        match self {
            Self::Vrrp => "vrrp_group_members",
            Self::Anycast => "anycast_group_members",
            Self::Multicast => "multicast_group_members",
        }
    }

    fn address_type(self) -> &'static str {
        match self {
            Self::Vrrp => "vrrp",
            Self::Anycast => "anycast",
            Self::Multicast => "multicast",
        }
    }
}

fn statement(db: &impl ConnectionTrait, sql: &str, values: Vec<Value>) -> Statement {
    Statement::from_sql_and_values(db.get_database_backend(), sql, values)
}

async fn select_one<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Option<T>, DbErr> {
    db.query_one_raw(statement(db, sql, values))
        .await?
        .as_ref()
        .map(|row| T::from_query_result(row, ""))
        .transpose()
}

async fn select_all<T: FromQueryResult>(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<Vec<T>, DbErr> {
    db.query_all_raw(statement(db, sql, values))
        .await?
        .iter()
        .map(|row| T::from_query_result(row, ""))
        .collect()
}

async fn execute(
    db: &impl ConnectionTrait,
    sql: &str,
    values: Vec<Value>,
) -> Result<ExecResult, DbErr> {
    db.execute_raw(statement(db, sql, values)).await
}

fn validate_text(
    value: Option<String>,
    max_chars: usize,
    field: &'static str,
) -> Result<Option<String>, IpamError> {
    let value = value.map(|value| value.trim().to_owned());
    if value
        .as_ref()
        .is_some_and(|value| value.chars().count() > max_chars)
    {
        return Err(IpamError::Invalid(field));
    }
    Ok(value.filter(|value| !value.is_empty()))
}

fn validate_required_text(
    value: String,
    max_chars: usize,
    field: &'static str,
) -> Result<String, IpamError> {
    let value = value.trim().to_owned();
    if value.is_empty() || value.chars().count() > max_chars {
        return Err(IpamError::Invalid(field));
    }
    Ok(value)
}

fn validate_management_state(value: Option<String>) -> Result<String, IpamError> {
    let value = value
        .unwrap_or_else(|| "managed".into())
        .trim()
        .to_ascii_lowercase();
    match value.as_str() {
        "managed" | "reserved" | "excluded" | "discovered" => Ok(value),
        _ => Err(IpamError::Invalid(
            "management_state must be managed, reserved, excluded, or discovered",
        )),
    }
}

pub fn normalize_address(value: &str) -> Result<(String, i32, String), IpamError> {
    let address: IpAddr = value
        .trim()
        .parse()
        .map_err(|_| IpamError::Invalid("address must be a valid IPv4 or IPv6 address"))?;
    let family = if address.is_ipv4() { 4 } else { 6 };
    let normalized = address.to_string();
    let scope = match address {
        IpAddr::V4(address) => ipv4_scope(address),
        IpAddr::V6(address) => ipv6_scope(address),
    };
    Ok((normalized, family, scope.into()))
}

fn ipv4_scope(address: Ipv4Addr) -> &'static str {
    if address.is_unspecified() {
        "unspecified"
    } else if address.is_loopback() {
        "loopback"
    } else if address.is_link_local() {
        "link_local"
    } else if address.is_multicast() {
        "multicast"
    } else if address.is_private() {
        "private"
    } else if address.is_broadcast() {
        "reserved"
    } else {
        "global"
    }
}

fn ipv6_scope(address: Ipv6Addr) -> &'static str {
    let first = address.segments()[0];
    if address.is_unspecified() {
        "unspecified"
    } else if address.is_loopback() {
        "loopback"
    } else if address.is_multicast() {
        "multicast"
    } else if (first & 0xffc0) == 0xfe80 {
        "link_local"
    } else if (first & 0xfe00) == 0xfc00 {
        "unique_local"
    } else {
        "global"
    }
}

pub fn normalize_prefix(value: &str) -> Result<(String, i32), IpamError> {
    let (address, length) = value
        .trim()
        .split_once('/')
        .ok_or(IpamError::Invalid("prefix must use CIDR notation"))?;
    let address: IpAddr = address
        .parse()
        .map_err(|_| IpamError::Invalid("prefix must contain a valid IPv4 or IPv6 address"))?;
    match address {
        IpAddr::V4(address) => {
            let length: u8 = length
                .parse()
                .map_err(|_| IpamError::Invalid("IPv4 prefix length must be between 0 and 32"))?;
            if length > 32 {
                return Err(IpamError::Invalid(
                    "IPv4 prefix length must be between 0 and 32",
                ));
            }
            let mask = if length == 0 {
                0
            } else {
                u32::MAX << (32 - length)
            };
            let network = Ipv4Addr::from(u32::from(address) & mask);
            Ok((format!("{network}/{length}"), 4))
        }
        IpAddr::V6(address) => {
            let length: u8 = length
                .parse()
                .map_err(|_| IpamError::Invalid("IPv6 prefix length must be between 0 and 128"))?;
            if length > 128 {
                return Err(IpamError::Invalid(
                    "IPv6 prefix length must be between 0 and 128",
                ));
            }
            let mask = if length == 0 {
                0
            } else {
                u128::MAX << (128 - length)
            };
            let network = Ipv6Addr::from(u128::from(address) & mask);
            Ok((format!("{network}/{length}"), 6))
        }
    }
}

fn validate_assignment_type(value: Option<String>) -> Result<String, IpamError> {
    let value = value
        .unwrap_or_else(|| "primary".into())
        .trim()
        .to_ascii_lowercase();
    match value.as_str() {
        "primary" | "secondary" | "loopback" | "service" => Ok(value),
        _ => Err(IpamError::Invalid(
            "assignment_type must be primary, secondary, loopback, or service",
        )),
    }
}

const PREFIX_SELECT: &str = r#"
SELECT prefix_row.id,
       prefix_row.tenant_id,
       prefix_row.prefix::text AS prefix,
       family(prefix_row.prefix) AS family,
       prefix_row.l2_domain_id,
       prefix_row.vrf_id,
       prefix_row.description,
       prefix_row.management_state,
       power(2::numeric, CASE WHEN family(prefix_row.prefix) = 4
                              THEN 32 - masklen(prefix_row.prefix)
                              ELSE 128 - masklen(prefix_row.prefix) END)::text AS total_addresses,
       count(DISTINCT assigned_address.id)::text AS allocated_addresses,
       greatest(
           power(2::numeric, CASE WHEN family(prefix_row.prefix) = 4
                                  THEN 32 - masklen(prefix_row.prefix)
                                  ELSE 128 - masklen(prefix_row.prefix) END)
           - CASE WHEN family(prefix_row.prefix) = 4 AND masklen(prefix_row.prefix) <= 30
                  THEN 2 ELSE 0 END
           - count(DISTINCT assigned_address.id),
           0
       )::text AS available_addresses,
       prefix_row.created_at,
       prefix_row.updated_at
  FROM ip_prefixes prefix_row
  LEFT JOIN ip_assignments assignment
    ON assignment.tenant_id = prefix_row.tenant_id
   AND assignment.vrf_id IS NOT DISTINCT FROM prefix_row.vrf_id
   AND (prefix_row.l2_domain_id IS NULL OR assignment.l2_domain_id = prefix_row.l2_domain_id)
   AND assignment.management_state <> 'excluded'
  LEFT JOIN ip_addresses assigned_address
    ON assigned_address.tenant_id = assignment.tenant_id
   AND assigned_address.id = assignment.ip_address_id
   AND assigned_address.address <<= prefix_row.prefix
"#;

pub async fn create_prefix(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreatePrefix,
) -> Result<Prefix, IpamError> {
    let (prefix, _) = normalize_prefix(&input.prefix)?;
    let description = validate_text(
        input.description,
        4000,
        "description must be at most 4000 characters",
    )?;
    let management_state = validate_management_state(input.management_state)?;
    let id = Uuid::new_v4();
    execute(
        db,
        "INSERT INTO ip_prefixes (id, tenant_id, prefix, l2_domain_id, vrf_id, description, management_state) VALUES ($1,$2,$3::cidr,$4,$5,$6,$7)",
        vec![
            id.into(), tenant_id.into(), prefix.into(), input.l2_domain_id.into(),
            input.vrf_id.into(), description.into(), management_state.into(),
        ],
    )
    .await?;
    get_prefix(db, tenant_id, id)
        .await?
        .ok_or(IpamError::NotFound)
}

pub async fn list_prefixes(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    family: Option<i32>,
    l2_domain_id: Option<Uuid>,
    vrf_filter: Option<Option<Uuid>>,
    limit: u64,
) -> Result<Vec<Prefix>, IpamError> {
    let mut sql = format!("{PREFIX_SELECT} WHERE prefix_row.tenant_id=$1");
    let mut values: Vec<Value> = vec![tenant_id.into()];
    if let Some(family) = family {
        values.push(family.into());
        sql.push_str(&format!(
            " AND family(prefix_row.prefix) = ${}",
            values.len()
        ));
    }
    if let Some(l2_domain_id) = l2_domain_id {
        values.push(l2_domain_id.into());
        sql.push_str(&format!(" AND prefix_row.l2_domain_id = ${}", values.len()));
    }
    if let Some(vrf_id) = vrf_filter {
        values.push(vrf_id.into());
        sql.push_str(&format!(
            " AND prefix_row.vrf_id IS NOT DISTINCT FROM ${}",
            values.len()
        ));
    }
    values.push(limit.min(MAX_LIST_LIMIT).into());
    sql.push_str(&format!(
        " GROUP BY prefix_row.id ORDER BY family(prefix_row.prefix), prefix_row.prefix, prefix_row.id LIMIT ${}",
        values.len()
    ));
    Ok(select_all(db, &sql, values).await?)
}

pub async fn get_prefix(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    prefix_id: Uuid,
) -> Result<Option<Prefix>, DbErr> {
    select_one(
        db,
        &format!("{PREFIX_SELECT} WHERE prefix_row.tenant_id=$1 AND prefix_row.id=$2 GROUP BY prefix_row.id"),
        vec![tenant_id.into(), prefix_id.into()],
    )
    .await
}

pub async fn update_prefix(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    prefix_id: Uuid,
    input: UpdatePrefix,
) -> Result<Option<Prefix>, IpamError> {
    if input.prefix.is_none()
        && input.l2_domain_id.is_none()
        && input.vrf_id.is_none()
        && input.description.is_none()
        && input.management_state.is_none()
    {
        return Err(IpamError::Invalid(
            "at least one Prefix field must be supplied",
        ));
    }
    let prefix = input
        .prefix
        .map(|value| normalize_prefix(&value).map(|(normalized, _)| normalized))
        .transpose()?;
    let (set_l2, l2_domain_id) = match input.l2_domain_id {
        Some(value) => (true, value),
        None => (false, None),
    };
    let (set_vrf, vrf_id) = match input.vrf_id {
        Some(value) => (true, value),
        None => (false, None),
    };
    let (set_description, description) = match input.description {
        Some(value) => (
            true,
            validate_text(value, 4000, "description must be at most 4000 characters")?,
        ),
        None => (false, None),
    };
    let management_state = input
        .management_state
        .map(|value| validate_management_state(Some(value)))
        .transpose()?;
    execute(
        db,
        "UPDATE ip_prefixes SET prefix=COALESCE($3::cidr,prefix), l2_domain_id=CASE WHEN $4 THEN $5 ELSE l2_domain_id END, vrf_id=CASE WHEN $6 THEN $7 ELSE vrf_id END, description=CASE WHEN $8 THEN $9 ELSE description END, management_state=COALESCE($10,management_state), updated_at=now() WHERE tenant_id=$1 AND id=$2",
        vec![
            tenant_id.into(), prefix_id.into(), prefix.into(), set_l2.into(), l2_domain_id.into(),
            set_vrf.into(), vrf_id.into(), set_description.into(), description.into(),
            management_state.into(),
        ],
    )
    .await?;
    get_prefix(db, tenant_id, prefix_id)
        .await
        .map_err(Into::into)
}

pub async fn delete_prefix(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    prefix_id: Uuid,
) -> Result<bool, DbErr> {
    Ok(execute(
        db,
        "DELETE FROM ip_prefixes WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), prefix_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn prefix_usage(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    prefix_id: Uuid,
) -> Result<Option<PrefixUsage>, DbErr> {
    select_one(
        db,
        r#"
        SELECT prefix_row.id AS prefix_id,
               prefix_row.prefix::text AS prefix,
               family(prefix_row.prefix) AS family,
               power(2::numeric, CASE WHEN family(prefix_row.prefix) = 4
                                      THEN 32 - masklen(prefix_row.prefix)
                                      ELSE 128 - masklen(prefix_row.prefix) END)::text AS total_addresses,
               count(DISTINCT assigned_address.id)::text AS allocated_addresses,
               greatest(
                   power(2::numeric, CASE WHEN family(prefix_row.prefix) = 4
                                          THEN 32 - masklen(prefix_row.prefix)
                                          ELSE 128 - masklen(prefix_row.prefix) END)
                   - CASE WHEN family(prefix_row.prefix) = 4 AND masklen(prefix_row.prefix) <= 30
                          THEN 2 ELSE 0 END
                   - count(DISTINCT assigned_address.id),
                   0
               )::text AS available_addresses
          FROM ip_prefixes prefix_row
          LEFT JOIN ip_assignments assignment
            ON assignment.tenant_id=prefix_row.tenant_id
           AND assignment.vrf_id IS NOT DISTINCT FROM prefix_row.vrf_id
           AND (prefix_row.l2_domain_id IS NULL OR assignment.l2_domain_id=prefix_row.l2_domain_id)
           AND assignment.management_state <> 'excluded'
          LEFT JOIN ip_addresses assigned_address
            ON assigned_address.tenant_id=assignment.tenant_id
           AND assigned_address.id=assignment.ip_address_id
           AND assigned_address.address <<= prefix_row.prefix
         WHERE prefix_row.tenant_id=$1 AND prefix_row.id=$2
         GROUP BY prefix_row.id
        "#,
        vec![tenant_id.into(), prefix_id.into()],
    )
    .await
}

const ADDRESS_SELECT: &str = r#"
SELECT address_row.id,
       address_row.tenant_id,
       host(address_row.address) AS address,
       family(address_row.address) AS family,
       address_row.address_type,
       address_row.scope,
       address_row.description,
       address_row.management_state,
       count(DISTINCT assignment.id) AS assignment_count,
       address_row.created_at,
       address_row.updated_at
  FROM ip_addresses address_row
  LEFT JOIN ip_assignments assignment
    ON assignment.tenant_id=address_row.tenant_id
   AND assignment.ip_address_id=address_row.id
"#;

pub async fn create_ip_address(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateIpAddress,
) -> Result<IpAddress, IpamError> {
    let (address, _, scope) = normalize_address(&input.address)?;
    if scope == "multicast" {
        return Err(IpamError::Invalid(
            "multicast addresses must be registered through a MulticastGroup",
        ));
    }
    let description = validate_text(
        input.description,
        4000,
        "description must be at most 4000 characters",
    )?;
    let management_state = validate_management_state(input.management_state)?;
    execute(
        db,
        "INSERT INTO ip_addresses (id,tenant_id,address,address_type,scope,description,management_state) VALUES ($1,$2,$3::inet,'unicast',$4,$5,$6)",
        vec![Uuid::new_v4().into(), tenant_id.into(), format!("{address}/{}", mask_len_for(&address)).into(), scope.into(), description.into(), management_state.into()],
    )
    .await?;
    get_ip_address_by_value(db, tenant_id, &address)
        .await?
        .ok_or(IpamError::NotFound)
}

fn mask_len_for(address: &str) -> u8 {
    if address.contains(':') { 128 } else { 32 }
}

async fn get_ip_address_by_value(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    address: &str,
) -> Result<Option<IpAddress>, DbErr> {
    select_one(
        db,
        &format!("{ADDRESS_SELECT} WHERE address_row.tenant_id=$1 AND address_row.address=$2::inet AND address_row.address_type='unicast' GROUP BY address_row.id"),
        vec![tenant_id.into(), format!("{address}/{}", mask_len_for(address)).into()],
    )
    .await
}

pub async fn list_ip_addresses(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    family: Option<i32>,
    search: Option<&str>,
    limit: u64,
) -> Result<Vec<IpAddress>, DbErr> {
    let mut sql = format!("{ADDRESS_SELECT} WHERE address_row.tenant_id=$1");
    let mut values: Vec<Value> = vec![tenant_id.into()];
    if let Some(family) = family {
        values.push(family.into());
        sql.push_str(&format!(
            " AND family(address_row.address)=${}",
            values.len()
        ));
    }
    if let Some(search) = search.filter(|value| !value.trim().is_empty()) {
        values.push(format!("%{}%", search.trim()).into());
        sql.push_str(&format!(
            " AND host(address_row.address) ILIKE ${}",
            values.len()
        ));
    }
    values.push(limit.min(MAX_LIST_LIMIT).into());
    sql.push_str(&format!(
        " GROUP BY address_row.id ORDER BY family(address_row.address), address_row.address, address_row.id LIMIT ${}",
        values.len()
    ));
    select_all(db, &sql, values).await
}

pub async fn get_ip_address(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    address_id: Uuid,
) -> Result<Option<IpAddress>, DbErr> {
    select_one(
        db,
        &format!("{ADDRESS_SELECT} WHERE address_row.tenant_id=$1 AND address_row.id=$2 GROUP BY address_row.id"),
        vec![tenant_id.into(), address_id.into()],
    )
    .await
}

pub async fn update_ip_address(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    address_id: Uuid,
    input: UpdateIpAddress,
) -> Result<Option<IpAddress>, IpamError> {
    if input.description.is_none() && input.management_state.is_none() {
        return Err(IpamError::Invalid(
            "at least one IP address field must be supplied",
        ));
    }
    let (set_description, description) = match input.description {
        Some(value) => (
            true,
            validate_text(value, 4000, "description must be at most 4000 characters")?,
        ),
        None => (false, None),
    };
    let management_state = input
        .management_state
        .map(|value| validate_management_state(Some(value)))
        .transpose()?;
    execute(
        db,
        "UPDATE ip_addresses SET description=CASE WHEN $3 THEN $4 ELSE description END, management_state=COALESCE($5,management_state), updated_at=now() WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), address_id.into(), set_description.into(), description.into(), management_state.into()],
    )
    .await?;
    get_ip_address(db, tenant_id, address_id)
        .await
        .map_err(Into::into)
}

pub async fn delete_ip_address(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    address_id: Uuid,
) -> Result<bool, DbErr> {
    Ok(execute(
        db,
        "DELETE FROM ip_addresses WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), address_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

const ASSIGNMENT_SELECT: &str = r#"
SELECT assignment.id,
       assignment.tenant_id,
       assignment.interface_id,
       interface_row.name AS interface_name,
       interface_row.resource_id,
       resource_row.name AS resource_name,
       assignment.ip_address_id,
       host(address_row.address) AS address,
       family(address_row.address) AS family,
       address_row.scope,
       assignment.l2_domain_id,
       domain_row.name AS l2_domain_name,
       assignment.vrf_id,
       vrf_row.name AS vrf_name,
       assignment.prefix_id,
       prefix_row.prefix::text AS prefix,
       assignment.assignment_type,
       assignment.management_state,
       assignment.created_at,
       assignment.updated_at
  FROM ip_assignments assignment
  JOIN interfaces interface_row
    ON interface_row.tenant_id=assignment.tenant_id AND interface_row.id=assignment.interface_id
  JOIN resources resource_row
    ON resource_row.tenant_id=interface_row.tenant_id AND resource_row.id=interface_row.resource_id
  JOIN ip_addresses address_row
    ON address_row.tenant_id=assignment.tenant_id AND address_row.id=assignment.ip_address_id
  JOIN l2_domains domain_row
    ON domain_row.tenant_id=assignment.tenant_id AND domain_row.id=assignment.l2_domain_id
  LEFT JOIN vrf_domains vrf_row
    ON vrf_row.tenant_id=assignment.tenant_id AND vrf_row.id=assignment.vrf_id
  LEFT JOIN ip_prefixes prefix_row
    ON prefix_row.tenant_id=assignment.tenant_id AND prefix_row.id=assignment.prefix_id
"#;

pub async fn create_ip_assignment(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateIpAssignment,
) -> Result<IpAssignment, IpamError> {
    let (address, _, scope) = normalize_address(&input.address)?;
    if scope == "multicast" {
        return Err(IpamError::Invalid(
            "multicast addresses cannot be allocated as unicast assignments",
        ));
    }
    let assignment_type = validate_assignment_type(input.assignment_type)?;
    let management_state = validate_management_state(input.management_state)?;
    let address_id = if let Some(row) = select_one::<AddressIdentity>(
        db,
        "INSERT INTO ip_addresses (id,tenant_id,address,address_type,scope) VALUES ($1,$2,$3::inet,'unicast',$4) ON CONFLICT (tenant_id,address) DO NOTHING RETURNING id,address_type",
        vec![Uuid::new_v4().into(), tenant_id.into(), format!("{address}/{}", mask_len_for(&address)).into(), scope.into()],
    )
    .await?
    {
        if row.address_type != "unicast" {
            return Err(IpamError::Conflict("this address is reserved for a VRRP, Anycast, or Multicast group"));
        }
        row.id
    } else {
        let row = select_one::<AddressIdentity>(
            db,
            "SELECT id,address_type FROM ip_addresses WHERE tenant_id=$1 AND address=$2::inet",
            vec![tenant_id.into(), format!("{address}/{}", mask_len_for(&address)).into()],
        )
        .await?
        .ok_or(IpamError::NotFound)?;
        if row.address_type != "unicast" {
            return Err(IpamError::Conflict("this address is reserved for a VRRP, Anycast, or Multicast group"));
        }
        row.id
    };
    execute(
        db,
        "INSERT INTO ip_assignments (id,tenant_id,interface_id,ip_address_id,l2_domain_id,vrf_id,prefix_id,assignment_type,management_state) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
        vec![Uuid::new_v4().into(), tenant_id.into(), input.interface_id.into(), address_id.into(), input.l2_domain_id.into(), input.vrf_id.into(), input.prefix_id.into(), assignment_type.into(), management_state.into()],
    )
    .await?;
    get_ip_assignment_by_address_scope(
        db,
        tenant_id,
        input.interface_id,
        address_id,
        input.l2_domain_id,
        input.vrf_id,
    )
    .await?
    .ok_or(IpamError::NotFound)
}

#[derive(FromQueryResult)]
struct AddressIdentity {
    id: Uuid,
    address_type: String,
}

async fn get_ip_assignment_by_address_scope(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Uuid,
    address_id: Uuid,
    l2_domain_id: Uuid,
    vrf_id: Option<Uuid>,
) -> Result<Option<IpAssignment>, DbErr> {
    select_one(
        db,
        &format!("{ASSIGNMENT_SELECT} WHERE assignment.tenant_id=$1 AND assignment.interface_id=$2 AND assignment.ip_address_id=$3 AND assignment.l2_domain_id=$4 AND assignment.vrf_id IS NOT DISTINCT FROM $5 ORDER BY assignment.id LIMIT 1"),
        vec![tenant_id.into(), interface_id.into(), address_id.into(), l2_domain_id.into(), vrf_id.into()],
    )
    .await
}

pub async fn list_ip_assignments(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Option<Uuid>,
    l2_domain_id: Option<Uuid>,
    vrf_filter: Option<Option<Uuid>>,
    family: Option<i32>,
    limit: u64,
) -> Result<Vec<IpAssignment>, DbErr> {
    let mut sql = format!("{ASSIGNMENT_SELECT} WHERE assignment.tenant_id=$1");
    let mut values: Vec<Value> = vec![tenant_id.into()];
    if let Some(interface_id) = interface_id {
        values.push(interface_id.into());
        sql.push_str(&format!(" AND assignment.interface_id=${}", values.len()));
    }
    if let Some(l2_domain_id) = l2_domain_id {
        values.push(l2_domain_id.into());
        sql.push_str(&format!(" AND assignment.l2_domain_id=${}", values.len()));
    }
    if let Some(vrf_id) = vrf_filter {
        values.push(vrf_id.into());
        sql.push_str(&format!(
            " AND assignment.vrf_id IS NOT DISTINCT FROM ${}",
            values.len()
        ));
    }
    if let Some(family) = family {
        values.push(family.into());
        sql.push_str(&format!(
            " AND family(address_row.address)=${}",
            values.len()
        ));
    }
    values.push(limit.min(MAX_LIST_LIMIT).into());
    sql.push_str(&format!(
        " ORDER BY family(address_row.address), address_row.address, assignment.created_at DESC LIMIT ${}",
        values.len()
    ));
    select_all(db, &sql, values).await
}

pub async fn get_ip_assignment(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    assignment_id: Uuid,
) -> Result<Option<IpAssignment>, DbErr> {
    select_one(
        db,
        &format!("{ASSIGNMENT_SELECT} WHERE assignment.tenant_id=$1 AND assignment.id=$2"),
        vec![tenant_id.into(), assignment_id.into()],
    )
    .await
}

pub async fn update_ip_assignment(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    assignment_id: Uuid,
    input: UpdateIpAssignment,
) -> Result<Option<IpAssignment>, IpamError> {
    if input.l2_domain_id.is_none()
        && input.vrf_id.is_none()
        && input.prefix_id.is_none()
        && input.assignment_type.is_none()
        && input.management_state.is_none()
    {
        return Err(IpamError::Invalid(
            "at least one assignment field must be supplied",
        ));
    }
    let (set_vrf, vrf_id) = match input.vrf_id {
        Some(value) => (true, value),
        None => (false, None),
    };
    let (set_prefix, prefix_id) = match input.prefix_id {
        Some(value) => (true, value),
        None => (false, None),
    };
    let assignment_type = input
        .assignment_type
        .map(|value| validate_assignment_type(Some(value)))
        .transpose()?;
    let management_state = input
        .management_state
        .map(|value| validate_management_state(Some(value)))
        .transpose()?;
    execute(
        db,
        "UPDATE ip_assignments SET l2_domain_id=COALESCE($3,l2_domain_id), vrf_id=CASE WHEN $4 THEN $5 ELSE vrf_id END, prefix_id=CASE WHEN $6 THEN $7 ELSE prefix_id END, assignment_type=COALESCE($8,assignment_type), management_state=COALESCE($9,management_state), updated_at=now() WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), assignment_id.into(), input.l2_domain_id.into(), set_vrf.into(), vrf_id.into(), set_prefix.into(), prefix_id.into(), assignment_type.into(), management_state.into()],
    )
    .await?;
    get_ip_assignment(db, tenant_id, assignment_id)
        .await
        .map_err(Into::into)
}

pub async fn delete_ip_assignment(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    assignment_id: Uuid,
) -> Result<bool, DbErr> {
    Ok(execute(
        db,
        "DELETE FROM ip_assignments WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), assignment_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn search(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    query: &str,
    family: Option<i32>,
    limit: u64,
) -> Result<Vec<SearchResult>, IpamError> {
    let query = query.trim();
    if query.is_empty() || query.chars().count() > 128 {
        return Err(IpamError::Invalid(
            "search query must be between 1 and 128 characters",
        ));
    }
    let wildcard = format!("%{query}%");
    let family_value: Value = family.into();
    let items = select_all(
        db,
        r#"
        SELECT kind, id, value, family, description
          FROM (
              SELECT 'address'::text AS kind,
                     address_row.id,
                     host(address_row.address) AS value,
                     family(address_row.address) AS family,
                     address_row.description
                FROM ip_addresses address_row
               WHERE address_row.tenant_id=$1 AND host(address_row.address) ILIKE $2
              UNION ALL
              SELECT 'prefix'::text AS kind,
                     prefix_row.id,
                     prefix_row.prefix::text AS value,
                     family(prefix_row.prefix) AS family,
                     prefix_row.description
                FROM ip_prefixes prefix_row
               WHERE prefix_row.tenant_id=$1 AND prefix_row.prefix::text ILIKE $2
          ) results
         WHERE ($3::integer IS NULL OR family=$3)
         ORDER BY family, value
         LIMIT $4
        "#,
        vec![
            tenant_id.into(),
            wildcard.into(),
            family_value,
            limit.min(MAX_LIST_LIMIT).into(),
        ],
    )
    .await?;
    Ok(items)
}

async fn ensure_special_address(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    address: &str,
    kind: SpecialGroupKind,
) -> Result<Uuid, IpamError> {
    let (address, _, scope) = normalize_address(address)?;
    if matches!(kind, SpecialGroupKind::Multicast) != (scope == "multicast") {
        return Err(IpamError::Invalid(match kind {
            SpecialGroupKind::Multicast => "Multicast group address must be in a multicast range",
            _ => "VRRP and Anycast group addresses must be unicast address values",
        }));
    }
    if scope == "unspecified" || scope == "reserved" {
        return Err(IpamError::Invalid(
            "unspecified and reserved addresses cannot be group addresses",
        ));
    }
    if let Some(identity) = select_one::<AddressIdentity>(
        db,
        "INSERT INTO ip_addresses (id,tenant_id,address,address_type,scope) VALUES ($1,$2,$3::inet,$4,$5) ON CONFLICT (tenant_id,address) DO NOTHING RETURNING id,address_type",
        vec![Uuid::new_v4().into(), tenant_id.into(), format!("{address}/{}", mask_len_for(&address)).into(), kind.address_type().into(), scope.into()],
    )
    .await?
    {
        if identity.address_type != kind.address_type() {
            return Err(IpamError::Conflict("this address is already registered with another address type"));
        }
        return Ok(identity.id);
    }
    let existing = select_one::<AddressIdentity>(
        db,
        "SELECT id,address_type FROM ip_addresses WHERE tenant_id=$1 AND address=$2::inet",
        vec![
            tenant_id.into(),
            format!("{address}/{}", mask_len_for(&address)).into(),
        ],
    )
    .await?
    .ok_or(IpamError::NotFound)?;
    if existing.address_type != kind.address_type() {
        return Err(IpamError::Conflict(
            "this address is already registered with another address type",
        ));
    }
    Ok(existing.id)
}

fn validate_group_input(input: &CreateSpecialGroup) -> Result<(String, Option<String>), IpamError> {
    let _ = validate_required_text(
        input.name.clone(),
        255,
        "group name is required (up to 255 characters)",
    )?;
    let description = validate_text(
        input.description.clone(),
        4000,
        "description must be at most 4000 characters",
    )?;
    Ok((input.name.trim().to_owned(), description))
}

const VRRP_GROUP_SELECT: &str = r#"
SELECT group_row.id,
       group_row.tenant_id,
       group_row.name,
       COALESCE(jsonb_agg(host(address_row.address) ORDER BY address_row.address)
           FILTER (WHERE address_row.id IS NOT NULL), '[]'::jsonb) AS addresses,
       group_row.l2_domain_id,
       domain_row.name AS l2_domain_name,
       group_row.vrf_id,
       vrf_row.name AS vrf_name,
       group_row.virtual_router_id,
       group_row.description,
       group_row.created_at,
       group_row.updated_at
  FROM vrrp_groups group_row
  JOIN l2_domains domain_row
    ON domain_row.tenant_id=group_row.tenant_id AND domain_row.id=group_row.l2_domain_id
  LEFT JOIN vrf_domains vrf_row
    ON vrf_row.tenant_id=group_row.tenant_id AND vrf_row.id=group_row.vrf_id
  LEFT JOIN vrrp_group_addresses group_address
    ON group_address.tenant_id=group_row.tenant_id AND group_address.group_id=group_row.id
  LEFT JOIN ip_addresses address_row
    ON address_row.tenant_id=group_address.tenant_id AND address_row.id=group_address.ip_address_id
"#;

const ANYCAST_GROUP_SELECT: &str = r#"
SELECT group_row.id,
       group_row.tenant_id,
       group_row.name,
       jsonb_build_array(host(address_row.address)) AS addresses,
       group_row.l2_domain_id,
       domain_row.name AS l2_domain_name,
       group_row.vrf_id,
       vrf_row.name AS vrf_name,
       NULL::integer AS virtual_router_id,
       group_row.description,
       group_row.created_at,
       group_row.updated_at
  FROM anycast_groups group_row
  JOIN ip_addresses address_row
    ON address_row.tenant_id=group_row.tenant_id AND address_row.id=group_row.ip_address_id
  JOIN l2_domains domain_row
    ON domain_row.tenant_id=group_row.tenant_id AND domain_row.id=group_row.l2_domain_id
  LEFT JOIN vrf_domains vrf_row
    ON vrf_row.tenant_id=group_row.tenant_id AND vrf_row.id=group_row.vrf_id
"#;

const MULTICAST_GROUP_SELECT: &str = r#"
SELECT group_row.id,
       group_row.tenant_id,
       group_row.name,
       jsonb_build_array(host(address_row.address)) AS addresses,
       group_row.l2_domain_id,
       domain_row.name AS l2_domain_name,
       group_row.vrf_id,
       vrf_row.name AS vrf_name,
       NULL::integer AS virtual_router_id,
       group_row.description,
       group_row.created_at,
       group_row.updated_at
  FROM multicast_groups group_row
  JOIN ip_addresses address_row
    ON address_row.tenant_id=group_row.tenant_id AND address_row.id=group_row.ip_address_id
  JOIN l2_domains domain_row
    ON domain_row.tenant_id=group_row.tenant_id AND domain_row.id=group_row.l2_domain_id
  LEFT JOIN vrf_domains vrf_row
    ON vrf_row.tenant_id=group_row.tenant_id AND vrf_row.id=group_row.vrf_id
"#;

fn group_select(kind: SpecialGroupKind) -> &'static str {
    match kind {
        SpecialGroupKind::Vrrp => VRRP_GROUP_SELECT,
        SpecialGroupKind::Anycast => ANYCAST_GROUP_SELECT,
        SpecialGroupKind::Multicast => MULTICAST_GROUP_SELECT,
    }
}

pub async fn create_vrrp_group(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateSpecialGroup,
) -> Result<SpecialGroup, IpamError> {
    let (name, description) = validate_group_input(&input)?;
    let virtual_router_id = input
        .virtual_router_id
        .filter(|value| (1..=255).contains(value))
        .ok_or(IpamError::Invalid(
            "virtual_router_id must be between 1 and 255",
        ))?;
    let address_id =
        ensure_special_address(db, tenant_id, &input.address, SpecialGroupKind::Vrrp).await?;
    let group_id = Uuid::new_v4();
    execute(
        db,
        "INSERT INTO vrrp_groups (id,tenant_id,name,l2_domain_id,vrf_id,virtual_router_id,description) VALUES ($1,$2,$3,$4,$5,$6,$7)",
        vec![group_id.into(), tenant_id.into(), name.into(), input.l2_domain_id.into(), input.vrf_id.into(), virtual_router_id.into(), description.into()],
    )
    .await?;
    execute(
        db,
        "INSERT INTO vrrp_group_addresses (tenant_id,group_id,ip_address_id) VALUES ($1,$2,$3)",
        vec![tenant_id.into(), group_id.into(), address_id.into()],
    )
    .await?;
    get_special_group(db, tenant_id, group_id, SpecialGroupKind::Vrrp)
        .await?
        .ok_or(IpamError::NotFound)
}

pub async fn create_anycast_group(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateSpecialGroup,
) -> Result<SpecialGroup, IpamError> {
    if input.virtual_router_id.is_some() {
        return Err(IpamError::Invalid(
            "virtual_router_id is only valid for VRRP groups",
        ));
    }
    let (name, description) = validate_group_input(&input)?;
    let address_id =
        ensure_special_address(db, tenant_id, &input.address, SpecialGroupKind::Anycast).await?;
    let group_id = Uuid::new_v4();
    execute(
        db,
        "INSERT INTO anycast_groups (id,tenant_id,name,ip_address_id,l2_domain_id,vrf_id,description) VALUES ($1,$2,$3,$4,$5,$6,$7)",
        vec![group_id.into(), tenant_id.into(), name.into(), address_id.into(), input.l2_domain_id.into(), input.vrf_id.into(), description.into()],
    )
    .await?;
    get_special_group(db, tenant_id, group_id, SpecialGroupKind::Anycast)
        .await?
        .ok_or(IpamError::NotFound)
}

pub async fn create_multicast_group(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateSpecialGroup,
) -> Result<SpecialGroup, IpamError> {
    if input.virtual_router_id.is_some() {
        return Err(IpamError::Invalid(
            "virtual_router_id is only valid for VRRP groups",
        ));
    }
    let (name, description) = validate_group_input(&input)?;
    let address_id =
        ensure_special_address(db, tenant_id, &input.address, SpecialGroupKind::Multicast).await?;
    let group_id = Uuid::new_v4();
    execute(
        db,
        "INSERT INTO multicast_groups (id,tenant_id,name,ip_address_id,l2_domain_id,vrf_id,description) VALUES ($1,$2,$3,$4,$5,$6,$7)",
        vec![group_id.into(), tenant_id.into(), name.into(), address_id.into(), input.l2_domain_id.into(), input.vrf_id.into(), description.into()],
    )
    .await?;
    get_special_group(db, tenant_id, group_id, SpecialGroupKind::Multicast)
        .await?
        .ok_or(IpamError::NotFound)
}

pub async fn list_special_groups(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    kind: SpecialGroupKind,
    limit: u64,
) -> Result<Vec<SpecialGroup>, DbErr> {
    let group_by = match kind {
        SpecialGroupKind::Vrrp => {
            " GROUP BY group_row.id, domain_row.name, vrf_row.name ORDER BY group_row.name, group_row.id LIMIT $2"
        }
        SpecialGroupKind::Anycast | SpecialGroupKind::Multicast => {
            " ORDER BY group_row.name, group_row.id LIMIT $2"
        }
    };
    select_all(
        db,
        &format!(
            "{} WHERE group_row.tenant_id=$1{group_by}",
            group_select(kind)
        ),
        vec![tenant_id.into(), limit.min(MAX_LIST_LIMIT).into()],
    )
    .await
}

pub async fn get_special_group(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    group_id: Uuid,
    kind: SpecialGroupKind,
) -> Result<Option<SpecialGroup>, DbErr> {
    let suffix = match kind {
        SpecialGroupKind::Vrrp => {
            " WHERE group_row.tenant_id=$1 AND group_row.id=$2 GROUP BY group_row.id, domain_row.name, vrf_row.name"
        }
        SpecialGroupKind::Anycast | SpecialGroupKind::Multicast => {
            " WHERE group_row.tenant_id=$1 AND group_row.id=$2"
        }
    };
    select_one(
        db,
        &format!("{}{suffix}", group_select(kind)),
        vec![tenant_id.into(), group_id.into()],
    )
    .await
}

pub async fn add_vrrp_group_address(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    group_id: Uuid,
    address: &str,
) -> Result<SpecialGroup, IpamError> {
    let address_id = ensure_special_address(db, tenant_id, address, SpecialGroupKind::Vrrp).await?;
    execute(
        db,
        "INSERT INTO vrrp_group_addresses (tenant_id,group_id,ip_address_id) VALUES ($1,$2,$3)",
        vec![tenant_id.into(), group_id.into(), address_id.into()],
    )
    .await?;
    get_special_group(db, tenant_id, group_id, SpecialGroupKind::Vrrp)
        .await?
        .ok_or(IpamError::NotFound)
}

pub async fn delete_vrrp_group_address(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    group_id: Uuid,
    address_id: Uuid,
) -> Result<bool, DbErr> {
    Ok(execute(
        db,
        "DELETE FROM vrrp_group_addresses WHERE tenant_id=$1 AND group_id=$2 AND ip_address_id=$3",
        vec![tenant_id.into(), group_id.into(), address_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

const VRRP_MEMBER_SELECT: &str = r#"
SELECT member.id, member.tenant_id, member.group_id, member.interface_id,
       interface_row.name AS interface_name, interface_row.resource_id,
       resource_row.name AS resource_name, member.priority, member.preempt,
       member.created_at
  FROM vrrp_group_members member
  JOIN interfaces interface_row
    ON interface_row.tenant_id=member.tenant_id AND interface_row.id=member.interface_id
  JOIN resources resource_row
    ON resource_row.tenant_id=interface_row.tenant_id AND resource_row.id=interface_row.resource_id
"#;

const ANYCAST_MEMBER_SELECT: &str = r#"
SELECT member.id, member.tenant_id, member.group_id, member.interface_id,
       interface_row.name AS interface_name, interface_row.resource_id,
       resource_row.name AS resource_name, NULL::integer AS priority,
       NULL::boolean AS preempt, member.created_at
  FROM anycast_group_members member
  JOIN interfaces interface_row
    ON interface_row.tenant_id=member.tenant_id AND interface_row.id=member.interface_id
  JOIN resources resource_row
    ON resource_row.tenant_id=interface_row.tenant_id AND resource_row.id=interface_row.resource_id
"#;

const MULTICAST_MEMBER_SELECT: &str = r#"
SELECT member.id, member.tenant_id, member.group_id, member.interface_id,
       interface_row.name AS interface_name, interface_row.resource_id,
       resource_row.name AS resource_name, NULL::integer AS priority,
       NULL::boolean AS preempt, member.created_at
  FROM multicast_group_members member
  JOIN interfaces interface_row
    ON interface_row.tenant_id=member.tenant_id AND interface_row.id=member.interface_id
  JOIN resources resource_row
    ON resource_row.tenant_id=interface_row.tenant_id AND resource_row.id=interface_row.resource_id
"#;

fn member_select(kind: SpecialGroupKind) -> &'static str {
    match kind {
        SpecialGroupKind::Vrrp => VRRP_MEMBER_SELECT,
        SpecialGroupKind::Anycast => ANYCAST_MEMBER_SELECT,
        SpecialGroupKind::Multicast => MULTICAST_MEMBER_SELECT,
    }
}

pub async fn list_special_group_members(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    group_id: Uuid,
    kind: SpecialGroupKind,
) -> Result<Vec<SpecialGroupMember>, DbErr> {
    select_all(
        db,
        &format!("{} WHERE member.tenant_id=$1 AND member.group_id=$2 ORDER BY interface_row.name, member.id", member_select(kind)),
        vec![tenant_id.into(), group_id.into()],
    )
    .await
}

pub async fn add_special_group_member(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    group_id: Uuid,
    kind: SpecialGroupKind,
    input: CreateSpecialGroupMember,
) -> Result<SpecialGroupMember, IpamError> {
    let member_id = Uuid::new_v4();
    match kind {
        SpecialGroupKind::Vrrp => {
            let priority = input.priority.unwrap_or(100);
            if !(1..=254).contains(&priority) {
                return Err(IpamError::Invalid(
                    "VRRP member priority must be between 1 and 254",
                ));
            }
            execute(
                db,
                "INSERT INTO vrrp_group_members (id,tenant_id,group_id,interface_id,priority,preempt) VALUES ($1,$2,$3,$4,$5,$6)",
                vec![member_id.into(), tenant_id.into(), group_id.into(), input.interface_id.into(), priority.into(), input.preempt.unwrap_or(true).into()],
            )
            .await?;
        }
        SpecialGroupKind::Anycast => {
            if input.priority.is_some() || input.preempt.is_some() {
                return Err(IpamError::Invalid(
                    "priority and preempt apply only to VRRP members",
                ));
            }
            execute(
                db,
                "INSERT INTO anycast_group_members (id,tenant_id,group_id,interface_id) VALUES ($1,$2,$3,$4)",
                vec![member_id.into(), tenant_id.into(), group_id.into(), input.interface_id.into()],
            )
            .await?;
        }
        SpecialGroupKind::Multicast => {
            if input.priority.is_some() || input.preempt.is_some() {
                return Err(IpamError::Invalid(
                    "priority and preempt apply only to VRRP members",
                ));
            }
            execute(
                db,
                "INSERT INTO multicast_group_members (id,tenant_id,group_id,interface_id) VALUES ($1,$2,$3,$4)",
                vec![member_id.into(), tenant_id.into(), group_id.into(), input.interface_id.into()],
            )
            .await?;
        }
    }
    select_one(
        db,
        &format!(
            "{} WHERE member.tenant_id=$1 AND member.id=$2",
            member_select(kind)
        ),
        vec![tenant_id.into(), member_id.into()],
    )
    .await?
    .ok_or(IpamError::NotFound)
}

pub async fn delete_special_group_member(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    group_id: Uuid,
    interface_id: Uuid,
    kind: SpecialGroupKind,
) -> Result<bool, DbErr> {
    Ok(execute(
        db,
        &format!(
            "DELETE FROM {} WHERE tenant_id=$1 AND group_id=$2 AND interface_id=$3",
            kind.member_table()
        ),
        vec![tenant_id.into(), group_id.into(), interface_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn delete_special_group(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    group_id: Uuid,
    kind: SpecialGroupKind,
) -> Result<bool, DbErr> {
    execute(
        db,
        &format!(
            "DELETE FROM {} WHERE tenant_id=$1 AND group_id=$2",
            kind.member_table()
        ),
        vec![tenant_id.into(), group_id.into()],
    )
    .await?;
    match kind {
        SpecialGroupKind::Vrrp => {
            execute(
                db,
                "DELETE FROM vrrp_group_addresses WHERE tenant_id=$1 AND group_id=$2",
                vec![tenant_id.into(), group_id.into()],
            )
            .await?;
        }
        SpecialGroupKind::Anycast | SpecialGroupKind::Multicast => {}
    }
    let result = execute(
        db,
        &format!(
            "DELETE FROM {} WHERE tenant_id=$1 AND id=$2",
            kind.group_table()
        ),
        vec![tenant_id.into(), group_id.into()],
    )
    .await?;
    Ok(result.rows_affected() > 0)
}

#[cfg(test)]
mod tests {
    use super::{
        UpdateIpAddress, UpdateIpAssignment, UpdatePrefix, ipv4_scope, ipv6_scope,
        normalize_address, normalize_prefix,
    };
    use std::net::Ipv4Addr;

    #[test]
    fn normalizes_ipv4_and_ipv6_addresses() {
        assert_eq!(normalize_address("192.0.2.10").unwrap().0, "192.0.2.10");
        assert_eq!(
            normalize_address("2001:0DB8:0:0::1").unwrap().0,
            "2001:db8::1"
        );
    }

    #[test]
    fn classifies_special_address_scopes() {
        assert_eq!(ipv4_scope(Ipv4Addr::new(169, 254, 10, 1)), "link_local");
        assert_eq!(ipv4_scope(Ipv4Addr::new(10, 0, 0, 1)), "private");
        assert_eq!(ipv6_scope("fe80::1".parse().unwrap()), "link_local");
        assert_eq!(ipv6_scope("fd00::1".parse().unwrap()), "unique_local");
    }

    #[test]
    fn normalizes_prefix_network_bits_and_accepts_both_families() {
        assert_eq!(
            normalize_prefix("192.0.2.129/24").unwrap(),
            ("192.0.2.0/24".into(), 4)
        );
        assert_eq!(
            normalize_prefix("2001:db8::1234/64").unwrap(),
            ("2001:db8::/64".into(), 6)
        );
        assert!(normalize_prefix("192.0.2.1/33").is_err());
        assert!(normalize_prefix("2001:db8::1/129").is_err());
    }

    #[test]
    fn nullable_patch_fields_distinguish_missing_from_explicit_null() {
        let unchanged: UpdatePrefix = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(unchanged.vrf_id, None);

        let cleared: UpdatePrefix =
            serde_json::from_value(serde_json::json!({"vrf_id": null, "description": null}))
                .unwrap();
        assert_eq!(cleared.vrf_id, Some(None));
        assert_eq!(cleared.l2_domain_id, None);
        assert_eq!(cleared.description, Some(None));

        let address: UpdateIpAddress =
            serde_json::from_value(serde_json::json!({"description": null})).unwrap();
        assert_eq!(address.description, Some(None));

        let assignment: UpdateIpAssignment =
            serde_json::from_value(serde_json::json!({"vrf_id": null, "prefix_id": null})).unwrap();
        assert_eq!(assignment.vrf_id, Some(None));
        assert_eq!(assignment.prefix_id, Some(None));
    }
}
