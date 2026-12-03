//! Tenant-scoped physical and logical network inventory.
//!
//! The SQL migration is the authoritative model. This module provides typed
//! API records and keeps network writes behind tenant-filtered operations.

use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DbErr, ExecResult, FromQueryResult, RuntimeErr, Statement, Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::serde_helpers::deserialize_nullable_field;

const MAX_LIST_LIMIT: u64 = 500;
type NullablePatch<T> = Option<Option<T>>;

#[derive(Debug)]
pub enum NetworkError {
    Invalid(&'static str),
    NotFound,
    Conflict(&'static str),
    Database(DbErr),
}

impl From<DbErr> for NetworkError {
    fn from(error: DbErr) -> Self {
        let database_error = match &error {
            DbErr::Exec(RuntimeErr::SqlxError(error))
            | DbErr::Query(RuntimeErr::SqlxError(error)) => error.as_database_error(),
            _ => None,
        };
        if database_error.as_ref().is_some_and(|database_error| {
            database_error.code().as_deref() == Some("23503")
                && database_error
                    .message()
                    .starts_with("update or delete on table")
        }) {
            return Self::Conflict("the network record is still referenced by another record");
        }
        match database_error
            .as_ref()
            .and_then(|database_error| database_error.code())
            .as_deref()
        {
            Some("23505") => {
                Self::Conflict("a network record with the same identity already exists")
            }
            Some("23514") => {
                Self::Conflict("the requested network relationship violates a topology constraint")
            }
            Some("23503") => Self::NotFound,
            _ => Self::Database(error),
        }
    }
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct Interface {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub name: String,
    pub interface_type: String,
    pub mac_address: Option<String>,
    pub mtu: Option<i32>,
    pub admin_state: String,
    pub oper_state: String,
    pub vlan_filtering: bool,
    pub vrf_id: Option<Uuid>,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateInterface {
    pub resource_id: Uuid,
    pub name: String,
    pub interface_type: String,
    pub mac_address: Option<String>,
    pub mtu: Option<i32>,
    pub admin_state: Option<String>,
    pub oper_state: Option<String>,
    pub vlan_filtering: Option<bool>,
    pub vrf_id: Option<Uuid>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateInterface {
    pub name: Option<String>,
    pub interface_type: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub mac_address: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub mtu: Option<Option<i32>>,
    pub admin_state: Option<String>,
    pub oper_state: Option<String>,
    pub vlan_filtering: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub vrf_id: Option<Option<Uuid>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct Port {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub port_number: String,
    pub face: Option<String>,
    pub position: Option<String>,
    pub connector: Option<String>,
    pub speed_bps: Option<i64>,
    pub standard: Option<String>,
    pub admin_state: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatePort {
    pub resource_id: Uuid,
    pub port_number: String,
    pub face: Option<String>,
    pub position: Option<String>,
    pub connector: Option<String>,
    pub speed_bps: Option<i64>,
    pub standard: Option<String>,
    pub admin_state: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdatePort {
    pub port_number: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub face: NullablePatch<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub position: NullablePatch<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub connector: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub speed_bps: Option<Option<i64>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub standard: Option<Option<String>>,
    pub admin_state: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct InterfaceRelation {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub source_interface_id: Uuid,
    pub target_interface_id: Uuid,
    pub kind: String,
    pub metadata: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateInterfaceRelation {
    pub source_interface_id: Uuid,
    pub target_interface_id: Uuid,
    pub kind: String,
    #[serde(default)]
    pub metadata: serde_json::Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateInterfaceRelation {
    pub kind: Option<String>,
    pub metadata: Option<serde_json::Value>,
}

#[derive(Debug, FromQueryResult)]
struct InterfaceRelationScope {
    source_resource_id: Uuid,
    target_resource_id: Uuid,
    source_type: String,
    target_type: String,
}

#[derive(Debug, FromQueryResult)]
struct InterfaceRelationMembership {
    kind: String,
    is_source: bool,
}

async fn validate_interface_relation_scope(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    source_interface_id: Uuid,
    target_interface_id: Uuid,
    kind: &str,
) -> Result<(), NetworkError> {
    let scope = select_one::<InterfaceRelationScope>(
        db,
        "SELECT source.resource_id AS source_resource_id, target.resource_id AS target_resource_id, source.interface_type AS source_type, target.interface_type AS target_type FROM interfaces source JOIN interfaces target ON target.tenant_id=source.tenant_id WHERE source.tenant_id=$1 AND source.id=$2 AND target.id=$3",
        vec![tenant_id.into(), source_interface_id.into(), target_interface_id.into()],
    )
    .await?
    .ok_or(NetworkError::NotFound)?;
    match kind {
        "bridge_member" => {
            if scope.source_type != "bridge"
                || matches!(scope.target_type.as_str(), "bridge" | "tunnel")
            {
                return Err(NetworkError::Conflict(
                    "bridge_member requires a Bridge source and a non-Bridge, non-tunnel member",
                ));
            }
        }
        "bond_member" => {
            if scope.source_type != "bond" || scope.target_type != "physical" {
                return Err(NetworkError::Conflict(
                    "bond_member requires a Bond source and a physical member",
                ));
            }
        }
        _ => return Ok(()),
    }
    if scope.source_resource_id != scope.target_resource_id {
        return Err(NetworkError::Conflict(
            "Bridge/Bond and member Interfaces must belong to the same Resource",
        ));
    }
    Ok(())
}

async fn validate_interface_type_change(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Uuid,
    new_type: &str,
) -> Result<(), NetworkError> {
    let memberships = select_all::<InterfaceRelationMembership>(
        db,
        "SELECT kind, source_interface_id = $2 AS is_source FROM interface_relations WHERE tenant_id = $1 AND (source_interface_id = $2 OR target_interface_id = $2)",
        vec![tenant_id.into(), interface_id.into()],
    )
    .await?;

    for membership in memberships {
        let valid = match (membership.kind.as_str(), membership.is_source) {
            ("bridge_member", true) => new_type == "bridge",
            ("bridge_member", false) => !matches!(new_type, "bridge" | "tunnel"),
            ("bond_member", true) => new_type == "bond",
            ("bond_member", false) => new_type == "physical",
            _ => true,
        };
        if !valid {
            return Err(NetworkError::Conflict(
                match (membership.kind.as_str(), membership.is_source) {
                    ("bridge_member", true) => {
                        "Interface type cannot change while it is the source of a Bridge membership"
                    }
                    ("bridge_member", false) => {
                        "Bridge members cannot be changed to Bridge or tunnel Interfaces"
                    }
                    ("bond_member", true) => {
                        "Interface type cannot change while it is the source of a Bond membership"
                    }
                    ("bond_member", false) => "Bond members must remain physical Interfaces",
                    _ => "Interface type is incompatible with an existing relation",
                },
            ));
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct InterfacePortBinding {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub interface_id: Uuid,
    pub port_id: Uuid,
    pub port_resource_id: Uuid,
    pub port_number: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetInterfacePortBinding {
    pub port_id: Uuid,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct Vrf {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub vrf_domain_id: Uuid,
    pub name: String,
    pub table_id: Option<i64>,
    pub route_distinguisher: Option<String>,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateVrf {
    pub resource_id: Uuid,
    pub vrf_domain_id: Option<Uuid>,
    pub name: String,
    pub table_id: Option<i64>,
    pub route_distinguisher: Option<String>,
    pub description: Option<String>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct VrfDomain {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateVrfDomain {
    pub name: String,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateVrfDomain {
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateVrf {
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub table_id: Option<Option<i64>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub route_distinguisher: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct L2Domain {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: String,
    pub kind: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateL2Domain {
    pub name: String,
    pub kind: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateL2Domain {
    pub name: Option<String>,
    pub kind: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct Vlan {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub scope_interface_id: Option<Uuid>,
    pub vlan_id: i32,
    pub name: Option<String>,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateVlan {
    pub resource_id: Uuid,
    pub scope_interface_id: Option<Uuid>,
    pub vlan_id: i32,
    pub name: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateVlan {
    pub vlan_id: Option<i32>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub scope_interface_id: Option<Option<Uuid>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub name: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct L2DomainVlan {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub l2_domain_id: Uuid,
    pub vlan_record_id: Uuid,
    pub vlan_id: i32,
    pub resource_id: Uuid,
    pub scope_interface_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddL2DomainVlan {
    pub vlan_record_id: Uuid,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct InterfaceL2DomainMembership {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub interface_id: Uuid,
    pub l2_domain_id: Uuid,
    pub vlan_record_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateInterfaceL2DomainMembership {
    pub interface_id: Uuid,
    pub l2_domain_id: Uuid,
    pub vlan_record_id: Option<Uuid>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct BridgeVlanMembership {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub bridge_interface_id: Uuid,
    pub port_interface_id: Uuid,
    pub vlan_record_id: Uuid,
    pub vlan_id: i32,
    pub tagged: bool,
    pub pvid: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateBridgeVlanMembership {
    pub bridge_interface_id: Uuid,
    pub port_interface_id: Uuid,
    pub vlan_record_id: Uuid,
    pub tagged: bool,
    #[serde(default)]
    pub pvid: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateBridgeVlanMembership {
    pub tagged: Option<bool>,
    pub pvid: Option<bool>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct Cable {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub label: Option<String>,
    pub cable_type: String,
    pub length_mm: Option<i32>,
    pub standard: Option<String>,
    pub status: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateCable {
    pub label: Option<String>,
    pub cable_type: Option<String>,
    pub length_mm: Option<i32>,
    pub standard: Option<String>,
    pub status: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateCable {
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub label: Option<Option<String>>,
    pub cable_type: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub length_mm: Option<Option<i32>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub standard: Option<Option<String>>,
    pub status: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct Connection {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub source_port_id: Uuid,
    pub target_port_id: Uuid,
    pub cable_id: Option<Uuid>,
    pub state: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateConnection {
    pub source_port_id: Uuid,
    pub target_port_id: Uuid,
    pub cable_id: Option<Uuid>,
    pub state: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateConnection {
    pub source_port_id: Option<Uuid>,
    pub target_port_id: Option<Uuid>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub cable_id: Option<Option<Uuid>>,
    pub state: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct PortLink {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub source_port_id: Uuid,
    pub target_port_id: Uuid,
    pub kind: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreatePortLink {
    pub source_port_id: Uuid,
    pub target_port_id: Uuid,
    pub kind: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdatePortLink {
    pub source_port_id: Option<Uuid>,
    pub target_port_id: Option<Uuid>,
    pub kind: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(FromQueryResult)]
struct PortLinkEndpoint {
    id: Uuid,
    resource_id: Uuid,
    face: Option<String>,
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

fn normalized_required(
    value: String,
    max: usize,
    field: &'static str,
) -> Result<String, NetworkError> {
    let value = value.trim().to_owned();
    if value.is_empty() || value.chars().count() > max {
        return Err(NetworkError::Invalid(field));
    }
    Ok(value)
}

fn normalized_optional(value: Option<String>, max: usize) -> Result<Option<String>, NetworkError> {
    let value = value
        .map(|item| item.trim().to_owned())
        .filter(|item| !item.is_empty());
    if value
        .as_ref()
        .is_some_and(|item| item.chars().count() > max)
    {
        return Err(NetworkError::Invalid(
            "optional text field exceeds its maximum length",
        ));
    }
    Ok(value)
}

fn normalize_mac(value: Option<String>) -> Result<Option<String>, NetworkError> {
    let value =
        normalized_optional(value, 17)?.map(|item| item.replace('-', ":").to_ascii_lowercase());
    if value.as_ref().is_some_and(|item| {
        item.len() != 17
            || !item
                .split(':')
                .all(|octet| octet.len() == 2 && octet.bytes().all(|byte| byte.is_ascii_hexdigit()))
    }) {
        return Err(NetworkError::Invalid(
            "mac_address must use six hexadecimal octets",
        ));
    }
    Ok(value)
}

fn validate_mtu(mtu: Option<i32>) -> Result<Option<i32>, NetworkError> {
    if mtu.is_some_and(|value| value <= 0) {
        return Err(NetworkError::Invalid("mtu must be a positive integer"));
    }
    Ok(mtu)
}

fn validate_state(value: Option<String>, default: &str) -> Result<String, NetworkError> {
    normalized_required(
        value.unwrap_or_else(|| default.to_owned()),
        80,
        "state must be between 1 and 80 characters",
    )
}

pub fn validate_create_interface(
    mut input: CreateInterface,
) -> Result<CreateInterface, NetworkError> {
    input.name = normalized_required(
        input.name,
        255,
        "interface name is required (up to 255 characters)",
    )?;
    input.interface_type = normalized_required(
        input.interface_type.to_ascii_lowercase(),
        80,
        "interface_type is required (up to 80 characters)",
    )?;
    input.mac_address = normalize_mac(input.mac_address)?;
    input.mtu = validate_mtu(input.mtu)?;
    input.admin_state = Some(validate_state(input.admin_state, "up")?);
    input.oper_state = Some(validate_state(input.oper_state, "unknown")?);
    input.description = normalized_optional(input.description, 2_000)?;
    Ok(input)
}

pub async fn create_interface(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateInterface,
) -> Result<Interface, NetworkError> {
    let input = validate_create_interface(input)?;
    select_one(
        db,
        "INSERT INTO interfaces (tenant_id, resource_id, name, interface_type, mac_address, mtu, admin_state, oper_state, vlan_filtering, vrf_id, description) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING *",
        vec![tenant_id.into(), input.resource_id.into(), input.name.into(), input.interface_type.into(), input.mac_address.into(), input.mtu.into(), input.admin_state.unwrap().into(), input.oper_state.unwrap().into(), input.vlan_filtering.unwrap_or(false).into(), input.vrf_id.into(), input.description.into()],
    )
    .await?
    .ok_or(NetworkError::NotFound)
}

pub async fn list_interfaces(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Option<Uuid>,
    limit: u64,
) -> Result<Vec<Interface>, NetworkError> {
    Ok(select_all(
        db,
        "SELECT * FROM interfaces WHERE tenant_id = $1 AND ($2::uuid IS NULL OR resource_id = $2) ORDER BY created_at DESC, id LIMIT $3",
        vec![tenant_id.into(), resource_id.into(), (limit.clamp(1, MAX_LIST_LIMIT) as i64).into()],
    )
    .await?)
}

pub async fn get_interface(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Uuid,
) -> Result<Option<Interface>, NetworkError> {
    Ok(select_one(
        db,
        "SELECT * FROM interfaces WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), interface_id.into()],
    )
    .await?)
}

pub async fn update_interface(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Uuid,
    mut input: UpdateInterface,
) -> Result<Option<Interface>, NetworkError> {
    if input.name.is_none()
        && input.interface_type.is_none()
        && input.mac_address.is_none()
        && input.mtu.is_none()
        && input.admin_state.is_none()
        && input.oper_state.is_none()
        && input.vlan_filtering.is_none()
        && input.vrf_id.is_none()
        && input.description.is_none()
    {
        return Err(NetworkError::Invalid(
            "at least one interface field must be supplied",
        ));
    }
    if let Some(name) = input.name.take() {
        input.name = Some(normalized_required(
            name,
            255,
            "interface name is required (up to 255 characters)",
        )?);
    }
    if let Some(kind) = input.interface_type.take() {
        input.interface_type = Some(normalized_required(
            kind.to_ascii_lowercase(),
            80,
            "interface_type is required (up to 80 characters)",
        )?);
        if let Some(new_type) = input.interface_type.as_deref() {
            validate_interface_type_change(db, tenant_id, interface_id, new_type).await?;
        }
    }
    if let Some(mac) = input.mac_address.take() {
        input.mac_address = Some(normalize_mac(mac)?);
    }
    if let Some(mtu) = input.mtu {
        validate_mtu(mtu)?;
    }
    if let Some(state) = input.admin_state.take() {
        input.admin_state = Some(validate_state(Some(state), "up")?);
    }
    if let Some(state) = input.oper_state.take() {
        input.oper_state = Some(validate_state(Some(state), "unknown")?);
    }
    if let Some(description) = input.description.take() {
        input.description = Some(normalized_optional(description, 2_000)?);
    }
    Ok(select_one(
        db,
        "UPDATE interfaces SET name = COALESCE($3, name), interface_type = COALESCE($4, interface_type), mac_address = CASE WHEN $5::boolean THEN $6::text ELSE mac_address END, mtu = CASE WHEN $7::boolean THEN $8::integer ELSE mtu END, admin_state = COALESCE($9, admin_state), oper_state = COALESCE($10, oper_state), vrf_id = CASE WHEN $11::boolean THEN $12::uuid ELSE vrf_id END, description = CASE WHEN $13::boolean THEN $14::text ELSE description END, vlan_filtering = COALESCE($15, vlan_filtering), updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING *",
        vec![tenant_id.into(), interface_id.into(), input.name.into(), input.interface_type.into(), input.mac_address.is_some().into(), input.mac_address.flatten().into(), input.mtu.is_some().into(), input.mtu.flatten().into(), input.admin_state.into(), input.oper_state.into(), input.vrf_id.is_some().into(), input.vrf_id.flatten().into(), input.description.is_some().into(), input.description.flatten().into(), input.vlan_filtering.into()],
    )
    .await?)
}

pub async fn delete_interface(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM interfaces WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), interface_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

fn normalize_port_face(value: Option<String>) -> Result<Option<String>, NetworkError> {
    Ok(normalized_optional(value, 80)?.map(|face| face.to_ascii_lowercase()))
}

fn legacy_port_face(position: &str) -> Option<&'static str> {
    match position.trim().to_ascii_lowercase().as_str() {
        "front" => Some("front"),
        "rear" | "back" => Some("rear"),
        _ => None,
    }
}

fn normalize_create_port_placement(
    face: Option<String>,
    position: Option<String>,
) -> Result<(Option<String>, Option<String>), NetworkError> {
    let mut face = normalize_port_face(face)?;
    let mut position = normalized_optional(position, 120)?;
    if let Some(value) = position.as_deref()
        && let Some(legacy_face) = legacy_port_face(value)
    {
        if face
            .as_deref()
            .is_some_and(|current| current != legacy_face)
        {
            return Err(NetworkError::Invalid(
                "legacy position and face must describe the same Port face",
            ));
        }
        face = Some(legacy_face.to_owned());
        position = None;
    }
    Ok((face, position))
}

fn normalize_update_port_placement(
    face: NullablePatch<String>,
    position: NullablePatch<String>,
) -> Result<(NullablePatch<String>, NullablePatch<String>), NetworkError> {
    let mut face = match face {
        Some(value) => Some(normalize_port_face(value)?),
        None => None,
    };
    let mut position = position;
    if let Some(Some(value)) = position.as_ref()
        && let Some(legacy_face) = legacy_port_face(value)
    {
        if face
            .as_ref()
            .is_some_and(|current| current.as_deref() != Some(legacy_face))
        {
            return Err(NetworkError::Invalid(
                "legacy position and face must describe the same Port face",
            ));
        }
        if face.is_none() {
            face = Some(Some(legacy_face.to_owned()));
        }
        position = Some(None);
    } else if let Some(value) = position.take() {
        position = Some(normalized_optional(value, 120)?);
    }
    Ok((face, position))
}

pub fn validate_create_port(mut input: CreatePort) -> Result<CreatePort, NetworkError> {
    input.port_number = normalized_required(
        input.port_number,
        80,
        "port_number is required (up to 80 characters)",
    )?;
    (input.face, input.position) = normalize_create_port_placement(input.face, input.position)?;
    input.connector = normalized_optional(input.connector, 80)?;
    input.standard = normalized_optional(input.standard, 120)?;
    input.admin_state = Some(validate_state(input.admin_state, "up")?);
    input.description = normalized_optional(input.description, 2_000)?;
    if input.speed_bps.is_some_and(|speed| speed <= 0) {
        return Err(NetworkError::Invalid("speed_bps must be positive"));
    }
    Ok(input)
}

pub async fn create_port(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreatePort,
) -> Result<Port, NetworkError> {
    let input = validate_create_port(input)?;
    select_one(db, "INSERT INTO ports (tenant_id, resource_id, port_number, face, position, connector, speed_bps, standard, admin_state, description) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING *", vec![tenant_id.into(), input.resource_id.into(), input.port_number.into(), input.face.into(), input.position.into(), input.connector.into(), input.speed_bps.into(), input.standard.into(), input.admin_state.unwrap().into(), input.description.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn list_ports(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Option<Uuid>,
    limit: u64,
) -> Result<Vec<Port>, NetworkError> {
    Ok(select_all(db, "SELECT * FROM ports WHERE tenant_id = $1 AND ($2::uuid IS NULL OR resource_id = $2) ORDER BY created_at DESC, id LIMIT $3", vec![tenant_id.into(), resource_id.into(), (limit.clamp(1, MAX_LIST_LIMIT) as i64).into()]).await?)
}

pub async fn get_port(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    port_id: Uuid,
) -> Result<Option<Port>, NetworkError> {
    Ok(select_one(
        db,
        "SELECT * FROM ports WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), port_id.into()],
    )
    .await?)
}

pub async fn update_port(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    port_id: Uuid,
    mut input: UpdatePort,
) -> Result<Option<Port>, NetworkError> {
    if input.port_number.is_none()
        && input.face.is_none()
        && input.position.is_none()
        && input.connector.is_none()
        && input.speed_bps.is_none()
        && input.standard.is_none()
        && input.admin_state.is_none()
        && input.description.is_none()
    {
        return Err(NetworkError::Invalid(
            "at least one port field must be supplied",
        ));
    }
    if let Some(value) = input.port_number.take() {
        input.port_number = Some(normalized_required(
            value,
            80,
            "port_number is required (up to 80 characters)",
        )?);
    }
    (input.face, input.position) =
        normalize_update_port_placement(input.face.take(), input.position.take())?;
    if let Some(value) = input.connector.take() {
        input.connector = Some(normalized_optional(value, 80)?);
    }
    if let Some(value) = input.standard.take() {
        input.standard = Some(normalized_optional(value, 120)?);
    }
    if let Some(value) = input.description.take() {
        input.description = Some(normalized_optional(value, 2_000)?);
    }
    if input.speed_bps.flatten().is_some_and(|speed| speed <= 0) {
        return Err(NetworkError::Invalid("speed_bps must be positive"));
    }
    if let Some(value) = input.admin_state.take() {
        input.admin_state = Some(validate_state(Some(value), "up")?);
    }
    Ok(select_one(db, "UPDATE ports SET port_number = COALESCE($3, port_number), face = CASE WHEN $4::boolean THEN $5::text ELSE face END, position = CASE WHEN $6::boolean THEN $7::text ELSE position END, connector = CASE WHEN $8::boolean THEN $9::text ELSE connector END, speed_bps = CASE WHEN $10::boolean THEN $11::bigint ELSE speed_bps END, standard = CASE WHEN $12::boolean THEN $13::text ELSE standard END, admin_state = COALESCE($14, admin_state), description = CASE WHEN $15::boolean THEN $16::text ELSE description END, updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING *", vec![tenant_id.into(), port_id.into(), input.port_number.into(), input.face.is_some().into(), input.face.flatten().into(), input.position.is_some().into(), input.position.flatten().into(), input.connector.is_some().into(), input.connector.flatten().into(), input.speed_bps.is_some().into(), input.speed_bps.flatten().into(), input.standard.is_some().into(), input.standard.flatten().into(), input.admin_state.into(), input.description.is_some().into(), input.description.flatten().into()]).await?)
}

pub async fn delete_port(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    port_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM ports WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), port_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn list_interface_relations(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Option<Uuid>,
    limit: u64,
) -> Result<Vec<InterfaceRelation>, NetworkError> {
    Ok(select_all(db, "SELECT * FROM interface_relations WHERE tenant_id = $1 AND ($2::uuid IS NULL OR source_interface_id = $2 OR target_interface_id = $2) ORDER BY created_at DESC, id LIMIT $3", vec![tenant_id.into(), interface_id.into(), (limit.clamp(1, MAX_LIST_LIMIT) as i64).into()]).await?)
}

pub async fn get_interface_relation(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    relation_id: Uuid,
) -> Result<Option<InterfaceRelation>, NetworkError> {
    Ok(select_one(
        db,
        "SELECT * FROM interface_relations WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), relation_id.into()],
    )
    .await?)
}

pub async fn create_interface_relation(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    mut input: CreateInterfaceRelation,
) -> Result<InterfaceRelation, NetworkError> {
    if input.source_interface_id == input.target_interface_id {
        return Err(NetworkError::Invalid(
            "source and target interfaces must be different",
        ));
    }
    input.kind = normalized_required(
        input.kind.to_ascii_lowercase(),
        100,
        "relation kind is required (up to 100 characters)",
    )?;
    validate_interface_relation_scope(
        db,
        tenant_id,
        input.source_interface_id,
        input.target_interface_id,
        &input.kind,
    )
    .await?;
    select_one(db, "INSERT INTO interface_relations (tenant_id, source_interface_id, target_interface_id, kind, metadata) VALUES ($1,$2,$3,$4,$5) RETURNING *", vec![tenant_id.into(), input.source_interface_id.into(), input.target_interface_id.into(), input.kind.into(), input.metadata.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn update_interface_relation(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    relation_id: Uuid,
    mut input: UpdateInterfaceRelation,
) -> Result<Option<InterfaceRelation>, NetworkError> {
    if input.kind.is_none() && input.metadata.is_none() {
        return Err(NetworkError::Invalid(
            "at least one relation field must be supplied",
        ));
    }
    if let Some(kind) = input.kind.take() {
        input.kind = Some(normalized_required(
            kind.to_ascii_lowercase(),
            100,
            "relation kind is required (up to 100 characters)",
        )?);
    }
    if let Some(kind) = input.kind.as_deref() {
        let relation = get_interface_relation(db, tenant_id, relation_id)
            .await?
            .ok_or(NetworkError::NotFound)?;
        validate_interface_relation_scope(
            db,
            tenant_id,
            relation.source_interface_id,
            relation.target_interface_id,
            kind,
        )
        .await?;
    }
    Ok(select_one(db, "UPDATE interface_relations SET kind = COALESCE($3, kind), metadata = COALESCE($4::jsonb, metadata), updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING *", vec![tenant_id.into(), relation_id.into(), input.kind.into(), input.metadata.map(|value| value.to_string()).into()]).await?)
}

pub async fn delete_interface_relation(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    relation_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM interface_relations WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), relation_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn get_interface_port_binding(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Uuid,
) -> Result<Option<InterfacePortBinding>, NetworkError> {
    Ok(select_one(db, "SELECT b.id, b.tenant_id, b.interface_id, p.id AS port_id, p.resource_id AS port_resource_id, p.port_number, b.created_at, b.updated_at FROM interface_port_bindings b JOIN ports p ON p.tenant_id = b.tenant_id AND p.id = b.port_id WHERE b.tenant_id = $1 AND b.interface_id = $2", vec![tenant_id.into(), interface_id.into()]).await?)
}

pub async fn set_interface_port_binding(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Uuid,
    input: SetInterfacePortBinding,
) -> Result<InterfacePortBinding, NetworkError> {
    execute(
        db,
        "INSERT INTO interface_port_bindings (tenant_id, interface_id, port_id) VALUES ($1,$2,$3) ON CONFLICT (tenant_id, interface_id) DO UPDATE SET port_id = EXCLUDED.port_id, updated_at = now()",
        vec![tenant_id.into(), interface_id.into(), input.port_id.into()],
    )
    .await?;
    get_interface_port_binding(db, tenant_id, interface_id)
        .await?
        .ok_or(NetworkError::NotFound)
}

pub async fn delete_interface_port_binding(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM interface_port_bindings WHERE tenant_id = $1 AND interface_id = $2",
        vec![tenant_id.into(), interface_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn create_vrf(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    mut input: CreateVrf,
) -> Result<Vrf, NetworkError> {
    input.name = normalized_required(
        input.name,
        255,
        "VRF name is required (up to 255 characters)",
    )?;
    input.route_distinguisher = normalized_optional(input.route_distinguisher, 120)?;
    input.description = normalized_optional(input.description, 2_000)?;
    if input.table_id.is_some_and(|id| id < 0) {
        return Err(NetworkError::Invalid("table_id must be zero or greater"));
    }
    select_one(db, "WITH created_domain AS (INSERT INTO vrf_domains (id,tenant_id,name,description) SELECT gen_random_uuid(),$1,$3,$6 WHERE $7::uuid IS NULL RETURNING id) INSERT INTO vrfs (tenant_id,resource_id,vrf_domain_id,name,table_id,route_distinguisher,description) VALUES ($1,$2,COALESCE($7::uuid,(SELECT id FROM created_domain)),$3,$4,$5,$6) RETURNING *", vec![tenant_id.into(), input.resource_id.into(), input.name.into(), input.table_id.into(), input.route_distinguisher.into(), input.description.into(), input.vrf_domain_id.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn create_vrf_domain(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    mut input: CreateVrfDomain,
) -> Result<VrfDomain, NetworkError> {
    input.name = normalized_required(
        input.name,
        255,
        "VRF Domain name is required (up to 255 characters)",
    )?;
    input.description = normalized_optional(input.description, 2_000)?;
    select_one(
        db,
        "INSERT INTO vrf_domains (id,tenant_id,name,description) VALUES (gen_random_uuid(),$1,$2,$3) RETURNING *",
        vec![tenant_id.into(), input.name.into(), input.description.into()],
    )
    .await?
    .ok_or(NetworkError::NotFound)
}

pub async fn list_vrf_domains(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<VrfDomain>, NetworkError> {
    Ok(select_all(
        db,
        "SELECT * FROM vrf_domains WHERE tenant_id=$1 ORDER BY name,id LIMIT $2",
        vec![
            tenant_id.into(),
            (limit.clamp(1, MAX_LIST_LIMIT) as i64).into(),
        ],
    )
    .await?)
}

pub async fn get_vrf_domain(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    domain_id: Uuid,
) -> Result<Option<VrfDomain>, NetworkError> {
    Ok(select_one(
        db,
        "SELECT * FROM vrf_domains WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), domain_id.into()],
    )
    .await?)
}

pub async fn update_vrf_domain(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    domain_id: Uuid,
    mut input: UpdateVrfDomain,
) -> Result<Option<VrfDomain>, NetworkError> {
    if input.name.is_none() && input.description.is_none() {
        return Err(NetworkError::Invalid(
            "at least one VRF Domain field must be supplied",
        ));
    }
    if let Some(name) = input.name.take() {
        input.name = Some(normalized_required(
            name,
            255,
            "VRF Domain name is required (up to 255 characters)",
        )?);
    }
    if let Some(description) = input.description.take() {
        input.description = Some(normalized_optional(description, 2_000)?);
    }
    Ok(select_one(
        db,
        "UPDATE vrf_domains SET name=COALESCE($3,name), description=CASE WHEN $4::boolean THEN $5::text ELSE description END, updated_at=now() WHERE tenant_id=$1 AND id=$2 RETURNING *",
        vec![tenant_id.into(), domain_id.into(), input.name.into(), input.description.is_some().into(), input.description.flatten().into()],
    )
    .await?)
}

pub async fn delete_vrf_domain(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    domain_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM vrf_domains WHERE tenant_id=$1 AND id=$2",
        vec![tenant_id.into(), domain_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn list_vrfs(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Option<Uuid>,
    limit: u64,
) -> Result<Vec<Vrf>, NetworkError> {
    Ok(select_all(
        db,
        "SELECT * FROM vrfs WHERE tenant_id = $1 AND ($2::uuid IS NULL OR resource_id = $2) ORDER BY name, id LIMIT $3",
        vec![
            tenant_id.into(),
            resource_id.into(),
            (limit.clamp(1, MAX_LIST_LIMIT) as i64).into(),
        ],
    )
    .await?)
}

pub async fn get_vrf(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    vrf_id: Uuid,
) -> Result<Option<Vrf>, NetworkError> {
    Ok(select_one(
        db,
        "SELECT * FROM vrfs WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), vrf_id.into()],
    )
    .await?)
}

pub async fn update_vrf(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    vrf_id: Uuid,
    mut input: UpdateVrf,
) -> Result<Option<Vrf>, NetworkError> {
    if input.name.is_none()
        && input.table_id.is_none()
        && input.route_distinguisher.is_none()
        && input.description.is_none()
    {
        return Err(NetworkError::Invalid(
            "at least one VRF field must be supplied",
        ));
    }
    if let Some(name) = input.name.take() {
        input.name = Some(normalized_required(
            name,
            255,
            "VRF name is required (up to 255 characters)",
        )?);
    }
    if let Some(value) = input.route_distinguisher.take() {
        input.route_distinguisher = Some(normalized_optional(value, 120)?);
    }
    if let Some(value) = input.description.take() {
        input.description = Some(normalized_optional(value, 2_000)?);
    }
    if input.table_id.flatten().is_some_and(|id| id < 0) {
        return Err(NetworkError::Invalid("table_id must be zero or greater"));
    }
    Ok(select_one(db, "UPDATE vrfs SET name = COALESCE($3, name), table_id = CASE WHEN $4::boolean THEN $5::bigint ELSE table_id END, route_distinguisher = CASE WHEN $6::boolean THEN $7::text ELSE route_distinguisher END, description = CASE WHEN $8::boolean THEN $9::text ELSE description END, updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING *", vec![tenant_id.into(), vrf_id.into(), input.name.into(), input.table_id.is_some().into(), input.table_id.flatten().into(), input.route_distinguisher.is_some().into(), input.route_distinguisher.flatten().into(), input.description.is_some().into(), input.description.flatten().into()]).await?)
}

pub async fn delete_vrf(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    vrf_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM vrfs WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), vrf_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn create_l2_domain(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    mut input: CreateL2Domain,
) -> Result<L2Domain, NetworkError> {
    input.name = normalized_required(
        input.name,
        255,
        "L2 domain name is required (up to 255 characters)",
    )?;
    input.kind = Some(normalized_required(
        input.kind.unwrap_or_else(|| "broadcast".into()),
        80,
        "L2 domain kind is required",
    )?);
    input.description = normalized_optional(input.description, 2_000)?;
    select_one(db, "INSERT INTO l2_domains (tenant_id, name, kind, description) VALUES ($1,$2,$3,$4) RETURNING *", vec![tenant_id.into(), input.name.into(), input.kind.unwrap().into(), input.description.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn list_l2_domains(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<L2Domain>, NetworkError> {
    Ok(select_all(
        db,
        "SELECT * FROM l2_domains WHERE tenant_id = $1 ORDER BY name, id LIMIT $2",
        vec![
            tenant_id.into(),
            (limit.clamp(1, MAX_LIST_LIMIT) as i64).into(),
        ],
    )
    .await?)
}

pub async fn get_l2_domain(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    domain_id: Uuid,
) -> Result<Option<L2Domain>, NetworkError> {
    Ok(select_one(
        db,
        "SELECT * FROM l2_domains WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), domain_id.into()],
    )
    .await?)
}

pub async fn update_l2_domain(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    domain_id: Uuid,
    mut input: UpdateL2Domain,
) -> Result<Option<L2Domain>, NetworkError> {
    if input.name.is_none() && input.kind.is_none() && input.description.is_none() {
        return Err(NetworkError::Invalid(
            "at least one L2 domain field must be supplied",
        ));
    }
    if let Some(name) = input.name.take() {
        input.name = Some(normalized_required(
            name,
            255,
            "L2 domain name is required (up to 255 characters)",
        )?);
    }
    if let Some(kind) = input.kind.take() {
        input.kind = Some(normalized_required(kind, 80, "L2 domain kind is required")?);
    }
    if let Some(description) = input.description.take() {
        input.description = Some(normalized_optional(description, 2_000)?);
    }
    Ok(select_one(db, "UPDATE l2_domains SET name = COALESCE($3, name), kind = COALESCE($4, kind), description = CASE WHEN $5::boolean THEN $6::text ELSE description END, updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING *", vec![tenant_id.into(), domain_id.into(), input.name.into(), input.kind.into(), input.description.is_some().into(), input.description.flatten().into()]).await?)
}

pub async fn delete_l2_domain(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    domain_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM l2_domains WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), domain_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn create_vlan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    mut input: CreateVlan,
) -> Result<Vlan, NetworkError> {
    if !(1..=4094).contains(&input.vlan_id) {
        return Err(NetworkError::Invalid("vlan_id must be between 1 and 4094"));
    }
    input.name = normalized_optional(input.name, 255)?;
    input.description = normalized_optional(input.description, 2_000)?;
    select_one(db, "INSERT INTO vlans (tenant_id, resource_id, scope_interface_id, vlan_id, name, description) VALUES ($1,$2,$3,$4,$5,$6) RETURNING *", vec![tenant_id.into(), input.resource_id.into(), input.scope_interface_id.into(), input.vlan_id.into(), input.name.into(), input.description.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn list_vlans(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Option<Uuid>,
    scope_interface_id: Option<Uuid>,
    limit: u64,
) -> Result<Vec<Vlan>, NetworkError> {
    Ok(select_all(db, "SELECT * FROM vlans WHERE tenant_id = $1 AND ($2::uuid IS NULL OR resource_id = $2) AND ($3::uuid IS NULL OR scope_interface_id = $3) ORDER BY vlan_id, id LIMIT $4", vec![tenant_id.into(), resource_id.into(), scope_interface_id.into(), (limit.clamp(1, MAX_LIST_LIMIT) as i64).into()]).await?)
}

pub async fn get_vlan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    vlan_record_id: Uuid,
) -> Result<Option<Vlan>, NetworkError> {
    Ok(select_one(
        db,
        "SELECT * FROM vlans WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), vlan_record_id.into()],
    )
    .await?)
}

pub async fn update_vlan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    vlan_record_id: Uuid,
    mut input: UpdateVlan,
) -> Result<Option<Vlan>, NetworkError> {
    if input.vlan_id.is_none()
        && input.scope_interface_id.is_none()
        && input.name.is_none()
        && input.description.is_none()
    {
        return Err(NetworkError::Invalid(
            "at least one VLAN field must be supplied",
        ));
    }
    if input.vlan_id.is_some_and(|id| !(1..=4094).contains(&id)) {
        return Err(NetworkError::Invalid("vlan_id must be between 1 and 4094"));
    }
    if let Some(value) = input.name.take() {
        input.name = Some(normalized_optional(value, 255)?);
    }
    if let Some(value) = input.description.take() {
        input.description = Some(normalized_optional(value, 2_000)?);
    }
    Ok(select_one(db, "UPDATE vlans SET vlan_id = COALESCE($3, vlan_id), scope_interface_id = CASE WHEN $4::boolean THEN $5::uuid ELSE scope_interface_id END, name = CASE WHEN $6::boolean THEN $7::text ELSE name END, description = CASE WHEN $8::boolean THEN $9::text ELSE description END, updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING *", vec![tenant_id.into(), vlan_record_id.into(), input.vlan_id.into(), input.scope_interface_id.is_some().into(), input.scope_interface_id.flatten().into(), input.name.is_some().into(), input.name.flatten().into(), input.description.is_some().into(), input.description.flatten().into()]).await?)
}

pub async fn delete_vlan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    vlan_record_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM vlans WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), vlan_record_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn add_l2_domain_vlan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    domain_id: Uuid,
    input: AddL2DomainVlan,
) -> Result<L2DomainVlan, NetworkError> {
    select_one(db, "INSERT INTO l2_domain_vlans (tenant_id, l2_domain_id, vlan_record_id) VALUES ($1,$2,$3) RETURNING id, tenant_id, l2_domain_id, vlan_record_id, (SELECT vlan_id FROM vlans WHERE tenant_id = $1 AND id = $3) AS vlan_id, (SELECT resource_id FROM vlans WHERE tenant_id = $1 AND id = $3) AS resource_id, (SELECT scope_interface_id FROM vlans WHERE tenant_id = $1 AND id = $3) AS scope_interface_id, created_at", vec![tenant_id.into(), domain_id.into(), input.vlan_record_id.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn list_l2_domain_vlans(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    domain_id: Uuid,
    limit: u64,
) -> Result<Vec<L2DomainVlan>, NetworkError> {
    Ok(select_all(db, "SELECT link.id, link.tenant_id, link.l2_domain_id, link.vlan_record_id, vlan.vlan_id, vlan.resource_id, vlan.scope_interface_id, link.created_at FROM l2_domain_vlans link JOIN vlans vlan ON vlan.tenant_id = link.tenant_id AND vlan.id = link.vlan_record_id WHERE link.tenant_id = $1 AND link.l2_domain_id = $2 ORDER BY vlan.vlan_id, vlan.id LIMIT $3", vec![tenant_id.into(), domain_id.into(), (limit.clamp(1, MAX_LIST_LIMIT) as i64).into()]).await?)
}

pub async fn remove_l2_domain_vlan(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    domain_id: Uuid,
    vlan_record_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(db, "DELETE FROM l2_domain_vlans WHERE tenant_id = $1 AND l2_domain_id = $2 AND vlan_record_id = $3", vec![tenant_id.into(), domain_id.into(), vlan_record_id.into()]).await?.rows_affected() > 0)
}

pub async fn create_interface_l2_domain_membership(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateInterfaceL2DomainMembership,
) -> Result<InterfaceL2DomainMembership, NetworkError> {
    select_one(db, "INSERT INTO interface_l2_domain_memberships (tenant_id, interface_id, l2_domain_id, vlan_record_id) VALUES ($1,$2,$3,$4) RETURNING *", vec![tenant_id.into(), input.interface_id.into(), input.l2_domain_id.into(), input.vlan_record_id.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn list_interface_l2_domain_memberships(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    interface_id: Option<Uuid>,
    limit: u64,
) -> Result<Vec<InterfaceL2DomainMembership>, NetworkError> {
    Ok(select_all(db, "SELECT * FROM interface_l2_domain_memberships WHERE tenant_id = $1 AND ($2::uuid IS NULL OR interface_id = $2) ORDER BY created_at DESC, id LIMIT $3", vec![tenant_id.into(), interface_id.into(), (limit.clamp(1, MAX_LIST_LIMIT) as i64).into()]).await?)
}

pub async fn delete_interface_l2_domain_membership(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    membership_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM interface_l2_domain_memberships WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), membership_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn create_bridge_vlan_membership(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateBridgeVlanMembership,
) -> Result<BridgeVlanMembership, NetworkError> {
    select_one(db, "INSERT INTO bridge_vlan_memberships (tenant_id, bridge_interface_id, port_interface_id, vlan_record_id, tagged, pvid) VALUES ($1,$2,$3,$4,$5,$6) RETURNING id, tenant_id, bridge_interface_id, port_interface_id, vlan_record_id, (SELECT vlan_id FROM vlans WHERE tenant_id = $1 AND id = $4) AS vlan_id, tagged, pvid, created_at, updated_at", vec![tenant_id.into(), input.bridge_interface_id.into(), input.port_interface_id.into(), input.vlan_record_id.into(), input.tagged.into(), input.pvid.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn list_bridge_vlan_memberships(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    bridge_interface_id: Option<Uuid>,
    limit: u64,
) -> Result<Vec<BridgeVlanMembership>, NetworkError> {
    Ok(select_all(db, "SELECT membership.id, membership.tenant_id, membership.bridge_interface_id, membership.port_interface_id, membership.vlan_record_id, vlan.vlan_id, membership.tagged, membership.pvid, membership.created_at, membership.updated_at FROM bridge_vlan_memberships membership JOIN vlans vlan ON vlan.tenant_id = membership.tenant_id AND vlan.id = membership.vlan_record_id WHERE membership.tenant_id = $1 AND ($2::uuid IS NULL OR membership.bridge_interface_id = $2) ORDER BY vlan.vlan_id, membership.port_interface_id LIMIT $3", vec![tenant_id.into(), bridge_interface_id.into(), (limit.clamp(1, MAX_LIST_LIMIT) as i64).into()]).await?)
}

pub async fn update_bridge_vlan_membership(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    membership_id: Uuid,
    input: UpdateBridgeVlanMembership,
) -> Result<Option<BridgeVlanMembership>, NetworkError> {
    if input.tagged.is_none() && input.pvid.is_none() {
        return Err(NetworkError::Invalid("tagged or pvid must be supplied"));
    }
    Ok(select_one(db, "UPDATE bridge_vlan_memberships SET tagged = COALESCE($3, tagged), pvid = COALESCE($4, pvid), updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING id, tenant_id, bridge_interface_id, port_interface_id, vlan_record_id, (SELECT vlan_id FROM vlans WHERE tenant_id = $1 AND id = vlan_record_id) AS vlan_id, tagged, pvid, created_at, updated_at", vec![tenant_id.into(), membership_id.into(), input.tagged.into(), input.pvid.into()]).await?)
}

pub async fn delete_bridge_vlan_membership(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    membership_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM bridge_vlan_memberships WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), membership_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn create_cable(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    mut input: CreateCable,
) -> Result<Cable, NetworkError> {
    input.label = normalized_optional(input.label, 255)?;
    input.cable_type = Some(normalized_required(
        input.cable_type.unwrap_or_else(|| "copper".into()),
        80,
        "cable_type is required",
    )?);
    input.standard = normalized_optional(input.standard, 120)?;
    input.status = Some(validate_state(input.status, "available")?);
    input.description = normalized_optional(input.description, 2_000)?;
    if input.length_mm.is_some_and(|length| length < 0) {
        return Err(NetworkError::Invalid("length_mm must be zero or greater"));
    }
    select_one(db, "INSERT INTO cables (tenant_id, label, cable_type, length_mm, standard, status, description) VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING *", vec![tenant_id.into(), input.label.into(), input.cable_type.unwrap().into(), input.length_mm.into(), input.standard.into(), input.status.unwrap().into(), input.description.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn list_cables(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<Cable>, NetworkError> {
    Ok(select_all(
        db,
        "SELECT * FROM cables WHERE tenant_id = $1 ORDER BY created_at DESC, id LIMIT $2",
        vec![
            tenant_id.into(),
            (limit.clamp(1, MAX_LIST_LIMIT) as i64).into(),
        ],
    )
    .await?)
}

pub async fn get_cable(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    cable_id: Uuid,
) -> Result<Option<Cable>, NetworkError> {
    Ok(select_one(
        db,
        "SELECT * FROM cables WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), cable_id.into()],
    )
    .await?)
}

pub async fn update_cable(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    cable_id: Uuid,
    mut input: UpdateCable,
) -> Result<Option<Cable>, NetworkError> {
    if input.label.is_none()
        && input.cable_type.is_none()
        && input.length_mm.is_none()
        && input.standard.is_none()
        && input.status.is_none()
        && input.description.is_none()
    {
        return Err(NetworkError::Invalid(
            "at least one cable field must be supplied",
        ));
    }
    if let Some(value) = input.label.take() {
        input.label = Some(normalized_optional(value, 255)?);
    }
    if let Some(value) = input.cable_type.take() {
        input.cable_type = Some(normalized_required(value, 80, "cable_type is required")?);
    }
    if let Some(value) = input.standard.take() {
        input.standard = Some(normalized_optional(value, 120)?);
    }
    if let Some(value) = input.description.take() {
        input.description = Some(normalized_optional(value, 2_000)?);
    }
    if let Some(value) = input.status.take() {
        input.status = Some(validate_state(Some(value), "available")?);
    }
    if input.length_mm.flatten().is_some_and(|length| length < 0) {
        return Err(NetworkError::Invalid("length_mm must be zero or greater"));
    }
    Ok(select_one(db, "UPDATE cables SET label = CASE WHEN $3::boolean THEN $4::text ELSE label END, cable_type = COALESCE($5, cable_type), length_mm = CASE WHEN $6::boolean THEN $7::integer ELSE length_mm END, standard = CASE WHEN $8::boolean THEN $9::text ELSE standard END, status = COALESCE($10, status), description = CASE WHEN $11::boolean THEN $12::text ELSE description END, updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING *", vec![tenant_id.into(), cable_id.into(), input.label.is_some().into(), input.label.flatten().into(), input.cable_type.into(), input.length_mm.is_some().into(), input.length_mm.flatten().into(), input.standard.is_some().into(), input.standard.flatten().into(), input.status.into(), input.description.is_some().into(), input.description.flatten().into()]).await?)
}

pub async fn delete_cable(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    cable_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM cables WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), cable_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn create_connection(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateConnection,
) -> Result<Connection, NetworkError> {
    if input.source_port_id == input.target_port_id {
        return Err(NetworkError::Invalid(
            "source and target ports must be different",
        ));
    }
    let state = validate_state(input.state, "connected")?;
    if !["planned", "connected", "disconnected"].contains(&state.as_str()) {
        return Err(NetworkError::Invalid(
            "state must be planned, connected, or disconnected",
        ));
    }
    select_one(db, "INSERT INTO connections (tenant_id, source_port_id, target_port_id, cable_id, state, description) VALUES ($1,$2,$3,$4,$5,$6) RETURNING *", vec![tenant_id.into(), input.source_port_id.into(), input.target_port_id.into(), input.cable_id.into(), state.into(), normalized_optional(input.description, 2_000)?.into()]).await?.ok_or(NetworkError::NotFound)
}

pub async fn list_connections(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    port_id: Option<Uuid>,
    limit: u64,
) -> Result<Vec<Connection>, NetworkError> {
    Ok(select_all(db, "SELECT * FROM connections WHERE tenant_id = $1 AND ($2::uuid IS NULL OR source_port_id = $2 OR target_port_id = $2) ORDER BY created_at DESC, id LIMIT $3", vec![tenant_id.into(), port_id.into(), (limit.clamp(1, MAX_LIST_LIMIT) as i64).into()]).await?)
}

pub async fn get_connection(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    connection_id: Uuid,
) -> Result<Option<Connection>, NetworkError> {
    Ok(select_one(
        db,
        "SELECT * FROM connections WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), connection_id.into()],
    )
    .await?)
}

pub async fn update_connection(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    connection_id: Uuid,
    mut input: UpdateConnection,
) -> Result<Option<Connection>, NetworkError> {
    if input.source_port_id.is_none()
        && input.target_port_id.is_none()
        && input.cable_id.is_none()
        && input.state.is_none()
        && input.description.is_none()
    {
        return Err(NetworkError::Invalid(
            "at least one connection field must be supplied",
        ));
    }
    if let Some(state) = input.state.take() {
        if !["planned", "connected", "disconnected"].contains(&state.as_str()) {
            return Err(NetworkError::Invalid(
                "state must be planned, connected, or disconnected",
            ));
        }
        input.state = Some(state);
    }
    if let Some(description) = input.description.take() {
        input.description = Some(normalized_optional(description, 2_000)?);
    }
    Ok(select_one(db, "UPDATE connections SET source_port_id = COALESCE($3, source_port_id), target_port_id = COALESCE($4, target_port_id), cable_id = CASE WHEN $5::boolean THEN $6::uuid ELSE cable_id END, state = COALESCE($7, state), description = CASE WHEN $8::boolean THEN $9::text ELSE description END, updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING *", vec![tenant_id.into(), connection_id.into(), input.source_port_id.into(), input.target_port_id.into(), input.cable_id.is_some().into(), input.cable_id.flatten().into(), input.state.into(), input.description.is_some().into(), input.description.flatten().into()]).await?)
}

pub async fn delete_connection(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    connection_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM connections WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), connection_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

pub async fn create_port_link(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreatePortLink,
) -> Result<PortLink, NetworkError> {
    if input.source_port_id == input.target_port_id {
        return Err(NetworkError::Invalid(
            "source and target Ports must be different",
        ));
    }
    let kind = normalized_required(
        input.kind.unwrap_or_else(|| "patch_panel_through".into()),
        80,
        "PortLink kind is required",
    )?;
    if kind != "patch_panel_through" {
        return Err(NetworkError::Invalid(
            "PortLink kind must be patch_panel_through",
        ));
    }
    validate_port_link_endpoints(db, tenant_id, input.source_port_id, input.target_port_id).await?;
    let description = normalized_optional(input.description, 2_000)?;
    select_one(
        db,
        "INSERT INTO port_links (tenant_id, source_port_id, target_port_id, kind, description) \
         VALUES ($1, $2, $3, $4, $5) RETURNING *",
        vec![
            tenant_id.into(),
            input.source_port_id.into(),
            input.target_port_id.into(),
            kind.into(),
            description.into(),
        ],
    )
    .await?
    .ok_or(NetworkError::NotFound)
}

async fn validate_port_link_endpoints(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    source_port_id: Uuid,
    target_port_id: Uuid,
) -> Result<(), NetworkError> {
    if source_port_id == target_port_id {
        return Err(NetworkError::Invalid(
            "source and target Ports must be different",
        ));
    }
    let endpoints: Vec<PortLinkEndpoint> = select_all(
        db,
        "SELECT id, resource_id, face FROM ports \
         WHERE tenant_id = $1 AND id IN ($2, $3)",
        vec![
            tenant_id.into(),
            source_port_id.into(),
            target_port_id.into(),
        ],
    )
    .await?;
    let source = endpoints
        .iter()
        .find(|endpoint| endpoint.id == source_port_id)
        .ok_or(NetworkError::NotFound)?;
    let target = endpoints
        .iter()
        .find(|endpoint| endpoint.id == target_port_id)
        .ok_or(NetworkError::NotFound)?;
    if source.resource_id != target.resource_id {
        return Err(NetworkError::Conflict(
            "PortLink endpoints must belong to the same Resource",
        ));
    }
    if source.face.as_deref() != Some("front") || target.face.as_deref() != Some("rear") {
        return Err(NetworkError::Conflict(
            "patch-panel PortLinks must connect a front Port to a rear Port",
        ));
    }
    Ok(())
}

pub async fn update_port_link(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    link_id: Uuid,
    mut input: UpdatePortLink,
) -> Result<Option<PortLink>, NetworkError> {
    if input.source_port_id.is_none()
        && input.target_port_id.is_none()
        && input.kind.is_none()
        && input.description.is_none()
    {
        return Err(NetworkError::Invalid(
            "at least one PortLink field must be supplied",
        ));
    }
    let Some(current) = select_one::<PortLink>(
        db,
        "SELECT * FROM port_links WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        vec![tenant_id.into(), link_id.into()],
    )
    .await?
    else {
        return Ok(None);
    };
    let source_port_id = input.source_port_id.unwrap_or(current.source_port_id);
    let target_port_id = input.target_port_id.unwrap_or(current.target_port_id);
    let kind = normalized_required(
        input.kind.take().unwrap_or(current.kind),
        80,
        "PortLink kind is required",
    )?;
    if kind != "patch_panel_through" {
        return Err(NetworkError::Invalid(
            "PortLink kind must be patch_panel_through",
        ));
    }
    validate_port_link_endpoints(db, tenant_id, source_port_id, target_port_id).await?;
    if let Some(description) = input.description.take() {
        input.description = Some(normalized_optional(description, 2_000)?);
    }
    Ok(select_one(
        db,
        "UPDATE port_links SET source_port_id = $3, target_port_id = $4, kind = $5, \
         description = CASE WHEN $6::boolean THEN $7::text ELSE description END, \
         updated_at = now() WHERE tenant_id = $1 AND id = $2 RETURNING *",
        vec![
            tenant_id.into(),
            link_id.into(),
            source_port_id.into(),
            target_port_id.into(),
            kind.into(),
            input.description.is_some().into(),
            input.description.flatten().into(),
        ],
    )
    .await?)
}

pub async fn list_port_links(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    port_id: Option<Uuid>,
    limit: u64,
) -> Result<Vec<PortLink>, NetworkError> {
    Ok(select_all(
        db,
        "SELECT link.* FROM port_links link \
         WHERE link.tenant_id = $1 \
           AND ($2::uuid IS NULL OR link.source_port_id = $2 OR link.target_port_id = $2) \
         ORDER BY link.created_at, link.id LIMIT $3",
        vec![
            tenant_id.into(),
            port_id.into(),
            (limit.clamp(1, MAX_LIST_LIMIT) as i64).into(),
        ],
    )
    .await?)
}

pub async fn delete_port_link(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    link_id: Uuid,
) -> Result<bool, NetworkError> {
    Ok(execute(
        db,
        "DELETE FROM port_links WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), link_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

#[cfg(test)]
mod tests {
    use super::{
        CreateInterface, CreatePort, UpdateCable, UpdateConnection, UpdateInterface,
        UpdateL2Domain, UpdatePort, UpdateVlan, UpdateVrf, normalize_create_port_placement,
        normalize_mac, normalize_update_port_placement, validate_create_interface,
        validate_create_port,
    };
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn normalizes_mac_addresses() {
        assert_eq!(
            normalize_mac(Some("AA-BB-CC-DD-EE-FF".into()))
                .unwrap()
                .as_deref(),
            Some("aa:bb:cc:dd:ee:ff")
        );
    }

    #[test]
    fn accepts_future_interface_types() {
        let input = validate_create_interface(CreateInterface {
            resource_id: Uuid::new_v4(),
            name: " en0 ".into(),
            interface_type: " new-hardware-kind ".into(),
            mac_address: None,
            mtu: Some(9000),
            admin_state: None,
            oper_state: None,
            vlan_filtering: None,
            vrf_id: None,
            description: None,
        })
        .unwrap();
        assert_eq!(input.interface_type, "new-hardware-kind");
    }

    #[test]
    fn rejects_invalid_port_speed() {
        let input = CreatePort {
            resource_id: Uuid::new_v4(),
            port_number: "1".into(),
            face: None,
            position: None,
            connector: None,
            speed_bps: Some(0),
            standard: None,
            admin_state: None,
            description: None,
        };
        assert!(validate_create_port(input).is_err());
    }

    #[test]
    fn keeps_port_face_distinct_from_descriptive_position() {
        let (face, position) =
            normalize_create_port_placement(Some(" FRONT ".into()), Some("rack 2 / slot 4".into()))
                .unwrap();
        assert_eq!(face.as_deref(), Some("front"));
        assert_eq!(position.as_deref(), Some("rack 2 / slot 4"));

        let (legacy_face, legacy_position) =
            normalize_create_port_placement(None, Some("Back".into())).unwrap();
        assert_eq!(legacy_face.as_deref(), Some("rear"));
        assert_eq!(legacy_position, None);

        assert!(
            normalize_create_port_placement(Some("front".into()), Some("rear".into())).is_err()
        );
    }

    #[test]
    fn nullable_network_patch_fields_distinguish_missing_null_and_value() {
        let absent: UpdateInterface = serde_json::from_value(json!({})).unwrap();
        assert_eq!(absent.mac_address, None);
        let cleared: UpdateInterface = serde_json::from_value(
            json!({"mac_address": null, "mtu": null, "vrf_id": null, "description": null}),
        )
        .unwrap();
        assert_eq!(cleared.mac_address, Some(None));
        assert_eq!(cleared.mtu, Some(None));
        assert_eq!(cleared.vrf_id, Some(None));
        assert_eq!(cleared.description, Some(None));
        let set: UpdateInterface = serde_json::from_value(json!({"mac_address":"02:00:00:00:00:01","mtu":9000,"vrf_id":"00000000-0000-0000-0000-000000000001","description":"uplink"})).unwrap();
        assert_eq!(set.mac_address, Some(Some("02:00:00:00:00:01".into())));
        assert_eq!(set.mtu, Some(Some(9000)));
        assert_eq!(set.description, Some(Some("uplink".into())));

        let port_clear: UpdatePort = serde_json::from_value(json!({"face":null,"position":null,"connector":null,"speed_bps":null,"standard":null,"description":null})).unwrap();
        assert_eq!(port_clear.face, Some(None));
        assert_eq!(port_clear.position, Some(None));
        assert_eq!(port_clear.connector, Some(None));
        assert_eq!(port_clear.speed_bps, Some(None));
        assert_eq!(port_clear.standard, Some(None));
        assert_eq!(port_clear.description, Some(None));
        let port_set: UpdatePort = serde_json::from_value(json!({"position":"front","connector":"SFP28","speed_bps":25000000000_i64,"standard":"25GBASE-SR","description":"uplink"})).unwrap();
        let (port_face, port_position) =
            normalize_update_port_placement(port_set.face, port_set.position).unwrap();
        assert_eq!(port_face, Some(Some("front".into())));
        assert_eq!(port_position, Some(None));
        assert_eq!(port_set.speed_bps, Some(Some(25_000_000_000)));

        let vrf_clear: UpdateVrf = serde_json::from_value(
            json!({"table_id":null,"route_distinguisher":null,"description":null}),
        )
        .unwrap();
        assert_eq!(vrf_clear.table_id, Some(None));
        assert_eq!(vrf_clear.route_distinguisher, Some(None));
        assert_eq!(vrf_clear.description, Some(None));
        let vlan_clear: UpdateVlan = serde_json::from_value(
            json!({"scope_interface_id":null,"name":null,"description":null}),
        )
        .unwrap();
        assert_eq!(vlan_clear.scope_interface_id, Some(None));
        assert_eq!(vlan_clear.name, Some(None));
        assert_eq!(vlan_clear.description, Some(None));
        let vlan_set: UpdateVlan = serde_json::from_value(json!({
            "scope_interface_id":"00000000-0000-0000-0000-000000000003",
            "name":"access",
            "description":"scoped"
        }))
        .unwrap();
        assert_eq!(
            vlan_set.scope_interface_id,
            Some(Some(
                Uuid::parse_str("00000000-0000-0000-0000-000000000003").unwrap()
            ))
        );
        let domain_clear: UpdateL2Domain =
            serde_json::from_value(json!({"description":null})).unwrap();
        assert_eq!(domain_clear.description, Some(None));

        let cable_clear: UpdateCable = serde_json::from_value(
            json!({"label":null,"length_mm":null,"standard":null,"description":null}),
        )
        .unwrap();
        assert_eq!(cable_clear.label, Some(None));
        assert_eq!(cable_clear.length_mm, Some(None));
        assert_eq!(cable_clear.standard, Some(None));
        assert_eq!(cable_clear.description, Some(None));
        let connection_clear: UpdateConnection =
            serde_json::from_value(json!({"cable_id":null,"description":null})).unwrap();
        assert_eq!(connection_clear.cable_id, Some(None));
        assert_eq!(connection_clear.description, Some(None));

        let connection_absent: UpdateConnection = serde_json::from_value(json!({})).unwrap();
        assert_eq!(connection_absent.cable_id, None);
        let connection_set: UpdateConnection = serde_json::from_value(
            json!({"cable_id":"00000000-0000-0000-0000-000000000002","description":"patch"}),
        )
        .unwrap();
        assert_eq!(
            connection_set.cable_id,
            Some(Some(
                Uuid::parse_str("00000000-0000-0000-0000-000000000002").unwrap()
            ))
        );
        assert_eq!(connection_set.description, Some(Some("patch".into())));
    }
}
