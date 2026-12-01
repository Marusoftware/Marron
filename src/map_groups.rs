//! Tenant-scoped visual grouping for map views.
//!
//! Membership points at shared Resource, VLAN, or L2Domain identifiers. It is
//! presentation metadata and never modifies the network model or map layout.

use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbErr, FromQueryResult, Statement, TransactionTrait, Value,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::auth;

#[derive(Debug)]
pub enum GroupError {
    Invalid(&'static str),
    NotFound,
    Conflict(&'static str),
    Database(DbErr),
}

impl From<DbErr> for GroupError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateGroup {
    pub name: String,
    pub group_kind: String,
    pub color: Option<String>,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddMember {
    pub member_kind: String,
    pub member_id: Uuid,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct MapGroup {
    pub id: Uuid,
    pub map_view_id: Uuid,
    pub name: String,
    pub group_kind: String,
    pub color: String,
    pub description: Option<String>,
    pub created_by_principal_id: Uuid,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Clone, Debug, Serialize, FromQueryResult)]
pub struct GroupMember {
    pub id: Uuid,
    pub group_id: Uuid,
    pub member_kind: String,
    pub member_id: Uuid,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Clone, Debug, Serialize)]
pub struct GroupDetails {
    #[serde(flatten)]
    pub group: MapGroup,
    pub members: Vec<GroupMember>,
}

pub fn validate_create_group(mut input: CreateGroup) -> Result<CreateGroup, GroupError> {
    input.name = input.name.trim().to_owned();
    input.group_kind = input.group_kind.trim().to_ascii_lowercase();
    input.color = input
        .color
        .map(|color| color.trim().to_owned())
        .filter(|color| !color.is_empty());
    input.description = input
        .description
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty());
    if input.name.is_empty() || input.name.chars().count() > 255 {
        return Err(GroupError::Invalid(
            "group name is required (up to 255 characters)",
        ));
    }
    if !matches!(input.group_kind.as_str(), "resource" | "vlan" | "l2_domain") {
        return Err(GroupError::Invalid(
            "group_kind must be resource, vlan, or l2_domain",
        ));
    }
    if input.color.as_ref().is_some_and(|color| {
        color.len() != 7
            || !color.starts_with('#')
            || !color[1..].bytes().all(|byte| byte.is_ascii_hexdigit())
    }) {
        return Err(GroupError::Invalid(
            "color must be a six digit hex color such as #6477d8",
        ));
    }
    if input
        .description
        .as_ref()
        .is_some_and(|value| value.chars().count() > 2000)
    {
        return Err(GroupError::Invalid(
            "description must be at most 2000 characters",
        ));
    }
    Ok(input)
}

pub async fn list_groups(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    map_view_id: Uuid,
) -> Result<Vec<GroupDetails>, GroupError> {
    let view_exists: Option<Exists> = fetch_one(
        db,
        "SELECT EXISTS(SELECT 1 FROM map_views WHERE tenant_id = $1 AND id = $2) AS exists",
        vec![tenant_id.into(), map_view_id.into()],
    )
    .await?;
    if !view_exists.is_some_and(|row| row.exists) {
        return Err(GroupError::NotFound);
    }
    let groups: Vec<MapGroup> = fetch_all(
        db,
        "SELECT id, map_view_id, name, group_kind, color, description, created_by_principal_id, created_at, updated_at \
         FROM map_groups WHERE tenant_id = $1 AND map_view_id = $2 ORDER BY created_at, id",
        vec![tenant_id.into(), map_view_id.into()],
    ).await?;
    let mut details = Vec::with_capacity(groups.len());
    for group in groups {
        details.push(get_group(db, tenant_id, group.id).await?);
    }
    Ok(details)
}

pub async fn create_group(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    map_view_id: Uuid,
    input: CreateGroup,
) -> Result<GroupDetails, GroupError> {
    let input = validate_create_group(input)?;
    let tx = db.begin().await?;
    let view_exists: Option<Exists> = fetch_one(
        &tx,
        "SELECT EXISTS(SELECT 1 FROM map_views WHERE tenant_id = $1 AND id = $2) AS exists",
        vec![tenant_id.into(), map_view_id.into()],
    )
    .await?;
    if !view_exists.is_some_and(|row| row.exists) {
        return Err(GroupError::NotFound);
    }
    let id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO map_groups (id, tenant_id, map_view_id, name, group_kind, color, description, created_by_principal_id) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        vec![
            id.into(), tenant_id.into(), map_view_id.into(), input.name.clone().into(),
            input.group_kind.clone().into(), input.color.clone().unwrap_or_else(|| "#6477d8".into()).into(),
            input.description.into(), principal_id.into(),
        ],
    ).await.map_err(map_unique_conflict)?;
    auth::append_audit(&tx, tenant_id, Some(principal_id), None, "map.group_created", json!({ "group_id": id, "view_id": map_view_id, "kind": input.group_kind, "name": input.name })).await?;
    tx.commit().await?;
    get_group(db, tenant_id, id).await
}

pub async fn get_group(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    group_id: Uuid,
) -> Result<GroupDetails, GroupError> {
    let group: Option<MapGroup> = fetch_one(
        db,
        "SELECT id, map_view_id, name, group_kind, color, description, created_by_principal_id, created_at, updated_at \
         FROM map_groups WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), group_id.into()],
    ).await?;
    let Some(group) = group else {
        return Err(GroupError::NotFound);
    };
    let members = fetch_all(
        db,
        "SELECT id, group_id, member_kind, member_id, created_at \
         FROM map_group_members WHERE tenant_id = $1 AND group_id = $2 ORDER BY created_at, id",
        vec![tenant_id.into(), group_id.into()],
    )
    .await?;
    Ok(GroupDetails { group, members })
}

pub async fn add_member(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    group_id: Uuid,
    input: AddMember,
) -> Result<GroupDetails, GroupError> {
    let kind = input.member_kind.trim().to_ascii_lowercase();
    let tx = db.begin().await?;
    let group: Option<GroupKind> = fetch_one(
        &tx,
        "SELECT group_kind FROM map_groups WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        vec![tenant_id.into(), group_id.into()],
    )
    .await?;
    let Some(group) = group else {
        return Err(GroupError::NotFound);
    };
    if kind != group.group_kind {
        return Err(GroupError::Conflict(
            "member_kind must match the visual group kind",
        ));
    }
    let exists_query = match kind.as_str() {
        "resource" => {
            "SELECT EXISTS(SELECT 1 FROM resources WHERE tenant_id = $1 AND id = $2) AS exists"
        }
        "vlan" => "SELECT EXISTS(SELECT 1 FROM vlans WHERE tenant_id = $1 AND id = $2) AS exists",
        "l2_domain" => {
            "SELECT EXISTS(SELECT 1 FROM l2_domains WHERE tenant_id = $1 AND id = $2) AS exists"
        }
        _ => {
            return Err(GroupError::Invalid(
                "member_kind must be resource, vlan, or l2_domain",
            ));
        }
    };
    let member_exists: Option<Exists> = fetch_one(
        &tx,
        exists_query,
        vec![tenant_id.into(), input.member_id.into()],
    )
    .await?;
    if !member_exists.is_some_and(|row| row.exists) {
        return Err(GroupError::NotFound);
    }
    let member_id = Uuid::new_v4();
    execute(
        &tx,
        "INSERT INTO map_group_members (id, tenant_id, group_id, member_kind, member_id) VALUES ($1, $2, $3, $4, $5)",
        vec![member_id.into(), tenant_id.into(), group_id.into(), kind.clone().into(), input.member_id.into()],
    ).await.map_err(map_unique_conflict)?;
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        None,
        "map.group_member_added",
        json!({ "group_id": group_id, "member_kind": kind, "member_id": input.member_id }),
    )
    .await?;
    tx.commit().await?;
    get_group(db, tenant_id, group_id).await
}

pub async fn remove_member(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    group_id: Uuid,
    member_id: Uuid,
) -> Result<bool, GroupError> {
    let tx = db.begin().await?;
    let deleted = execute(
        &tx,
        "DELETE FROM map_group_members WHERE tenant_id = $1 AND group_id = $2 AND id = $3",
        vec![tenant_id.into(), group_id.into(), member_id.into()],
    )
    .await?;
    if deleted.rows_affected() == 0 {
        return Err(GroupError::NotFound);
    }
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        None,
        "map.group_member_removed",
        json!({ "group_id": group_id, "member_id": member_id }),
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn delete_group(
    db: &DatabaseConnection,
    tenant_id: Uuid,
    principal_id: Uuid,
    group_id: Uuid,
) -> Result<bool, GroupError> {
    let tx = db.begin().await?;
    let group_exists: Option<GroupId> = fetch_one(
        &tx,
        "SELECT id FROM map_groups WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        vec![tenant_id.into(), group_id.into()],
    )
    .await?;
    if group_exists.is_none() {
        return Err(GroupError::NotFound);
    }
    execute(
        &tx,
        "DELETE FROM map_group_members WHERE tenant_id = $1 AND group_id = $2",
        vec![tenant_id.into(), group_id.into()],
    )
    .await?;
    let deleted = execute(
        &tx,
        "DELETE FROM map_groups WHERE tenant_id = $1 AND id = $2",
        vec![tenant_id.into(), group_id.into()],
    )
    .await?;
    if deleted.rows_affected() == 0 {
        return Err(GroupError::NotFound);
    }
    auth::append_audit(
        &tx,
        tenant_id,
        Some(principal_id),
        None,
        "map.group_deleted",
        json!({ "group_id": group_id }),
    )
    .await?;
    tx.commit().await?;
    Ok(true)
}

#[derive(FromQueryResult)]
struct Exists {
    exists: bool,
}
#[derive(FromQueryResult)]
struct GroupKind {
    group_kind: String,
}
#[derive(FromQueryResult)]
struct GroupId {
    #[allow(dead_code)]
    id: Uuid,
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
) -> Result<sea_orm::ExecResult, DbErr> {
    db.execute_raw(statement(db, sql, values)).await
}

fn map_unique_conflict(error: DbErr) -> GroupError {
    match &error {
        DbErr::Exec(sea_orm::RuntimeErr::SqlxError(error))
        | DbErr::Query(sea_orm::RuntimeErr::SqlxError(error))
            if error
                .as_database_error()
                .and_then(|value| value.code())
                .as_deref()
                == Some("23505") =>
        {
            GroupError::Conflict("the group name or membership already exists")
        }
        _ => GroupError::Database(error),
    }
}

#[cfg(test)]
mod tests {
    use super::{CreateGroup, GroupError, validate_create_group};

    #[test]
    fn validates_resource_vlan_and_l2domain_group_kinds() {
        for kind in ["resource", "vlan", "l2_domain"] {
            let group = validate_create_group(CreateGroup {
                name: "  Operations  ".into(),
                group_kind: kind.into(),
                color: Some("#6477D8".into()),
                description: None,
            })
            .unwrap();
            assert_eq!(group.name, "Operations");
            assert_eq!(group.group_kind, kind);
        }
    }

    #[test]
    fn rejects_unknown_kind_and_invalid_color() {
        let unknown = validate_create_group(CreateGroup {
            name: "bad".into(),
            group_kind: "interface".into(),
            color: None,
            description: None,
        });
        assert!(matches!(unknown, Err(GroupError::Invalid(_))));
        let invalid_color = validate_create_group(CreateGroup {
            name: "group".into(),
            group_kind: "resource".into(),
            color: Some("red".into()),
            description: None,
        });
        assert!(matches!(invalid_color, Err(GroupError::Invalid(_))));
    }
}
