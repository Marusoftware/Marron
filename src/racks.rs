//! Rack placement metadata attached to the shared Resource registry.
//!
//! A Rack remains a Resource. This module stores its physical unit capacity and
//! the placement of other Resources without copying their inventory records.

use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DbErr, ExecResult, FromQueryResult, RuntimeErr, Statement, Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::serde_helpers::deserialize_nullable_field;

const MAX_RACK_UNITS: i32 = 100;
const MAX_LIST_LIMIT: u64 = 100;

#[derive(Debug)]
pub enum RackError {
    Invalid(&'static str),
    NotFound,
    Conflict(&'static str),
    Database(DbErr),
}

impl From<DbErr> for RackError {
    fn from(error: DbErr) -> Self {
        let database_error = match &error {
            DbErr::Exec(RuntimeErr::SqlxError(error))
            | DbErr::Query(RuntimeErr::SqlxError(error)) => error.as_database_error(),
            _ => None,
        };
        match database_error
            .as_ref()
            .and_then(|database_error| database_error.code())
            .as_deref()
        {
            Some("23505" | "23514") => {
                Self::Conflict("the Rack placement conflicts with an existing constraint")
            }
            Some("23503") => Self::NotFound,
            _ => Self::Database(error),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRack {
    pub resource_id: Uuid,
    pub total_units: i32,
    pub location: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateRack {
    pub total_units: Option<i32>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub location: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    pub description: Option<Option<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRackMount {
    pub resource_id: Uuid,
    pub start_u: i32,
    pub height_u: i32,
    pub side: Option<String>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct RackMount {
    pub id: Uuid,
    pub rack_id: Uuid,
    pub mounted_resource_id: Uuid,
    pub resource_name: String,
    pub resource_kind: String,
    pub start_u: i32,
    pub height_u: i32,
    pub side: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize)]
pub struct RackDetails {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub resource_id: Uuid,
    pub resource_name: String,
    pub total_units: i32,
    pub location: Option<String>,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub mounts: Vec<RackMount>,
}

#[derive(FromQueryResult)]
struct RackRecord {
    id: Uuid,
    tenant_id: Uuid,
    resource_id: Uuid,
    resource_name: String,
    total_units: i32,
    location: Option<String>,
    description: Option<String>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

fn statement(db: &impl ConnectionTrait, sql: &str, values: Vec<Value>) -> Statement {
    Statement::from_sql_and_values(db.get_database_backend(), sql, values)
}

async fn fetch_one<T: FromQueryResult>(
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

async fn fetch_all<T: FromQueryResult>(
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

fn validate_units(units: i32) -> Result<(), RackError> {
    if !(1..=MAX_RACK_UNITS).contains(&units) {
        return Err(RackError::Invalid("total_units must be between 1 and 100"));
    }
    Ok(())
}

fn normalize_optional(
    value: Option<String>,
    max_length: usize,
    field: &'static str,
) -> Result<Option<String>, RackError> {
    let value = value
        .map(|item| item.trim().to_owned())
        .filter(|item| !item.is_empty());
    if value
        .as_ref()
        .is_some_and(|item| item.chars().count() > max_length)
    {
        return Err(RackError::Invalid(field));
    }
    Ok(value)
}

async fn get_rack_record(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    rack_id: Uuid,
) -> Result<Option<RackRecord>, DbErr> {
    fetch_one(
        db,
        "SELECT rack.id, rack.tenant_id, rack.resource_id, resource.name AS resource_name, \
                rack.total_units, rack.location, rack.description, rack.created_at, rack.updated_at \
           FROM racks rack \
           JOIN resources resource ON resource.tenant_id = rack.tenant_id AND resource.id = rack.resource_id \
          WHERE rack.tenant_id = $1 AND rack.id = $2",
        vec![tenant_id.into(), rack_id.into()],
    )
    .await
}

pub async fn list_racks(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<RackDetails>, RackError> {
    let records: Vec<RackRecord> = fetch_all(
        db,
        "SELECT rack.id, rack.tenant_id, rack.resource_id, resource.name AS resource_name, \
                rack.total_units, rack.location, rack.description, rack.created_at, rack.updated_at \
           FROM racks rack \
           JOIN resources resource ON resource.tenant_id = rack.tenant_id AND resource.id = rack.resource_id \
          WHERE rack.tenant_id = $1 ORDER BY resource.name, rack.id LIMIT $2",
        vec![tenant_id.into(), (limit.clamp(1, MAX_LIST_LIMIT) as i64).into()],
    )
    .await?;
    let mut racks = Vec::with_capacity(records.len());
    for record in records {
        let mounts = list_mounts(db, tenant_id, record.id).await?;
        racks.push(RackDetails {
            id: record.id,
            tenant_id: record.tenant_id,
            resource_id: record.resource_id,
            resource_name: record.resource_name,
            total_units: record.total_units,
            location: record.location,
            description: record.description,
            created_at: record.created_at,
            updated_at: record.updated_at,
            mounts,
        });
    }
    Ok(racks)
}

pub async fn get_rack(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    rack_id: Uuid,
) -> Result<Option<RackDetails>, RackError> {
    let Some(record) = get_rack_record(db, tenant_id, rack_id).await? else {
        return Ok(None);
    };
    let mounts = list_mounts(db, tenant_id, rack_id).await?;
    Ok(Some(RackDetails {
        id: record.id,
        tenant_id: record.tenant_id,
        resource_id: record.resource_id,
        resource_name: record.resource_name,
        total_units: record.total_units,
        location: record.location,
        description: record.description,
        created_at: record.created_at,
        updated_at: record.updated_at,
        mounts,
    }))
}

pub async fn create_rack(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateRack,
) -> Result<RackDetails, RackError> {
    validate_units(input.total_units)?;
    let location = normalize_optional(
        input.location,
        255,
        "location must be at most 255 characters",
    )?;
    let description = normalize_optional(
        input.description,
        2_000,
        "description must be at most 2000 characters",
    )?;
    let Some(resource) = crate::resources::get(db, tenant_id, input.resource_id).await? else {
        return Err(RackError::NotFound);
    };
    if !resource.kind.eq_ignore_ascii_case("rack") {
        return Err(RackError::Invalid(
            "Rack profile requires a Resource with kind 'rack'",
        ));
    }
    let rack_id = Uuid::new_v4();
    execute(
        db,
        "INSERT INTO racks (id, tenant_id, resource_id, total_units, location, description) \
         VALUES ($1, $2, $3, $4, $5, $6)",
        vec![
            rack_id.into(),
            tenant_id.into(),
            input.resource_id.into(),
            input.total_units.into(),
            location.into(),
            description.into(),
        ],
    )
    .await?;
    get_rack(db, tenant_id, rack_id)
        .await?
        .ok_or(RackError::NotFound)
}

pub async fn update_rack(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    rack_id: Uuid,
    mut input: UpdateRack,
) -> Result<Option<RackDetails>, RackError> {
    if input.total_units.is_none() && input.location.is_none() && input.description.is_none() {
        return Err(RackError::Invalid(
            "at least one Rack field must be supplied",
        ));
    }
    if let Some(units) = input.total_units {
        validate_units(units)?;
    }
    if let Some(value) = input.location.take() {
        input.location = Some(normalize_optional(
            value,
            255,
            "location must be at most 255 characters",
        )?);
    }
    if let Some(value) = input.description.take() {
        input.description = Some(normalize_optional(
            value,
            2_000,
            "description must be at most 2000 characters",
        )?);
    }
    let updated = fetch_one::<RackRecord>(
        db,
        "UPDATE racks SET total_units = COALESCE($3, total_units), \
                location = CASE WHEN $4::boolean THEN $5::text ELSE location END, \
                description = CASE WHEN $6::boolean THEN $7::text ELSE description END, \
                updated_at = now() WHERE tenant_id = $1 AND id = $2 \
         RETURNING id, tenant_id, resource_id, \
                   (SELECT name FROM resources WHERE tenant_id = racks.tenant_id AND id = racks.resource_id) AS resource_name, \
                   total_units, location, description, created_at, updated_at",
        vec![
            tenant_id.into(),
            rack_id.into(),
            input.total_units.into(),
            input.location.is_some().into(),
            input.location.flatten().into(),
            input.description.is_some().into(),
            input.description.flatten().into(),
        ],
    )
    .await?;
    let Some(_) = updated else {
        return Ok(None);
    };
    get_rack(db, tenant_id, rack_id).await
}

pub async fn delete_rack(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    rack_id: Uuid,
) -> Result<bool, RackError> {
    Ok(execute(
        db,
        "DELETE FROM racks WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), rack_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

async fn list_mounts(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    rack_id: Uuid,
) -> Result<Vec<RackMount>, DbErr> {
    fetch_all(
        db,
        "SELECT mount.id, mount.rack_id, mount.mounted_resource_id, \
                resource.name AS resource_name, resource.kind AS resource_kind, \
                mount.start_u, mount.height_u, mount.side, mount.created_at \
           FROM rack_mounts mount \
           JOIN resources resource ON resource.tenant_id = mount.tenant_id AND resource.id = mount.mounted_resource_id \
          WHERE mount.tenant_id = $1 AND mount.rack_id = $2 \
          ORDER BY mount.start_u, resource.name, mount.id",
        vec![tenant_id.into(), rack_id.into()],
    )
    .await
}

pub async fn add_mount(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    rack_id: Uuid,
    input: CreateRackMount,
) -> Result<RackMount, RackError> {
    if input.start_u < 1 || input.start_u > MAX_RACK_UNITS {
        return Err(RackError::Invalid("start_u must be between 1 and 100"));
    }
    if input.height_u < 1 || input.height_u > MAX_RACK_UNITS {
        return Err(RackError::Invalid("height_u must be between 1 and 100"));
    }
    if input.start_u + input.height_u - 1 > MAX_RACK_UNITS {
        return Err(RackError::Invalid("Rack mount cannot exceed 100U"));
    }
    let side = input
        .side
        .unwrap_or_else(|| "front".into())
        .trim()
        .to_ascii_lowercase();
    if !matches!(side.as_str(), "front" | "rear" | "both") {
        return Err(RackError::Invalid("side must be front, rear, or both"));
    }
    let mount_id = Uuid::new_v4();
    execute(
        db,
        "INSERT INTO rack_mounts (id, tenant_id, rack_id, mounted_resource_id, start_u, height_u, side) \
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
        vec![
            mount_id.into(),
            tenant_id.into(),
            rack_id.into(),
            input.resource_id.into(),
            input.start_u.into(),
            input.height_u.into(),
            side.into(),
        ],
    )
    .await?;
    fetch_one(
        db,
        "SELECT mount.id, mount.rack_id, mount.mounted_resource_id, \
                resource.name AS resource_name, resource.kind AS resource_kind, \
                mount.start_u, mount.height_u, mount.side, mount.created_at \
           FROM rack_mounts mount \
           JOIN resources resource ON resource.tenant_id = mount.tenant_id AND resource.id = mount.mounted_resource_id \
          WHERE mount.tenant_id = $1 AND mount.id = $2",
        vec![tenant_id.into(), mount_id.into()],
    )
    .await?
    .ok_or(RackError::NotFound)
}

pub async fn remove_mount(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    rack_id: Uuid,
    mount_id: Uuid,
) -> Result<bool, RackError> {
    Ok(execute(
        db,
        "DELETE FROM rack_mounts WHERE tenant_id = $1 AND rack_id = $2 AND id = $3",
        vec![tenant_id.into(), rack_id.into(), mount_id.into()],
    )
    .await?
    .rows_affected()
        > 0)
}

#[cfg(test)]
mod tests {
    use super::{CreateRackMount, RackError, validate_units};
    use uuid::Uuid;

    #[test]
    fn rack_capacity_is_bounded() {
        assert!(validate_units(1).is_ok());
        assert!(validate_units(100).is_ok());
        assert!(matches!(validate_units(0), Err(RackError::Invalid(_))));
        assert!(matches!(validate_units(101), Err(RackError::Invalid(_))));
    }

    #[test]
    fn rack_mount_input_carries_explicit_geometry() {
        let input = CreateRackMount {
            resource_id: Uuid::new_v4(),
            start_u: 10,
            height_u: 2,
            side: Some("rear".into()),
        };
        assert_eq!(input.start_u, 10);
        assert_eq!(input.height_u, 2);
        assert_eq!(input.side.as_deref(), Some("rear"));
    }
}
