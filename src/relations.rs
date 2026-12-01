use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DbErr, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, RuntimeErr, Set,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::entities::{relation, resource};

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RelationPlane {
    Physical,
    Logical,
}

impl RelationPlane {
    fn as_str(self) -> &'static str {
        match self {
            Self::Physical => "physical",
            Self::Logical => "logical",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRelation {
    pub source_resource_id: Uuid,
    pub target_resource_id: Uuid,
    pub kind: String,
    pub plane: RelationPlane,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateRelation {
    pub kind: Option<String>,
    pub plane: Option<RelationPlane>,
}

#[derive(Debug, Serialize)]
pub struct Relation {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub source_resource_id: Uuid,
    pub target_resource_id: Uuid,
    pub kind: String,
    pub plane: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub fn validate(mut input: CreateRelation) -> Result<CreateRelation, &'static str> {
    input.kind = input.kind.trim().to_owned();
    if input.kind.is_empty() || input.kind.chars().count() > 100 {
        return Err("kind is required (up to 100 characters)");
    }
    if input.source_resource_id == input.target_resource_id {
        return Err("source and target resources must be different");
    }
    Ok(input)
}

impl From<relation::Model> for Relation {
    fn from(model: relation::Model) -> Self {
        Self {
            id: model.id,
            tenant_id: model.tenant_id,
            source_resource_id: model.source_resource_id,
            target_resource_id: model.target_resource_id,
            kind: model.kind,
            plane: model.plane,
            created_at: model.created_at,
            updated_at: model.updated_at,
        }
    }
}

#[derive(Debug)]
pub enum CreateError {
    Invalid(&'static str),
    MissingResource,
    Duplicate,
    Database(DbErr),
}

impl From<DbErr> for CreateError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

pub async fn create(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateRelation,
) -> Result<Relation, CreateError> {
    let input = validate(input).map_err(CreateError::Invalid)?;

    let endpoints = resource::Entity::find()
        .filter(resource::Column::TenantId.eq(tenant_id))
        .filter(resource::Column::Id.is_in([input.source_resource_id, input.target_resource_id]))
        .all(db)
        .await?;
    if endpoints.len() != 2 {
        return Err(CreateError::MissingResource);
    }

    let plane = input.plane.as_str();
    if relation::Entity::find()
        .filter(relation::Column::TenantId.eq(tenant_id))
        .filter(relation::Column::SourceResourceId.eq(input.source_resource_id))
        .filter(relation::Column::TargetResourceId.eq(input.target_resource_id))
        .filter(relation::Column::Kind.eq(input.kind.clone()))
        .filter(relation::Column::Plane.eq(plane))
        .one(db)
        .await?
        .is_some()
    {
        return Err(CreateError::Duplicate);
    }

    let now = Utc::now();
    let model = relation::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        source_resource_id: Set(input.source_resource_id),
        target_resource_id: Set(input.target_resource_id),
        kind: Set(input.kind),
        plane: Set(plane.into()),
        created_at: Set(now),
        updated_at: Set(now),
    }
    .insert(db)
    .await
    .map_err(|error| {
        if is_duplicate_relation(&error) {
            CreateError::Duplicate
        } else {
            CreateError::Database(error)
        }
    })?;

    Ok(model.into())
}

fn is_duplicate_relation(error: &DbErr) -> bool {
    let runtime_error = match error {
        DbErr::Exec(error) | DbErr::Query(error) => error,
        _ => return false,
    };
    let RuntimeErr::SqlxError(error) = runtime_error else {
        return false;
    };
    error
        .as_database_error()
        .is_some_and(|db_error| db_error.constraint() == Some("relations_unique"))
}

pub async fn list(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<Relation>, DbErr> {
    let models = relation::Entity::find()
        .filter(relation::Column::TenantId.eq(tenant_id))
        .order_by_desc(relation::Column::CreatedAt)
        .order_by_asc(relation::Column::Id)
        .limit(limit)
        .all(db)
        .await?;

    Ok(models.into_iter().map(Into::into).collect())
}

pub async fn update(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    relation_id: Uuid,
    input: UpdateRelation,
) -> Result<Option<Relation>, CreateError> {
    let input = validate_update(input).map_err(CreateError::Invalid)?;
    let Some(model) = relation::Entity::find_by_id(relation_id)
        .filter(relation::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    let mut active: relation::ActiveModel = model.into();
    if let Some(kind) = input.kind {
        active.kind = Set(kind);
    }
    if let Some(plane) = input.plane {
        active.plane = Set(plane.as_str().into());
    }
    active.updated_at = Set(Utc::now());
    let model = active.update(db).await.map_err(|error| {
        if is_duplicate_relation(&error) {
            CreateError::Duplicate
        } else {
            CreateError::Database(error)
        }
    })?;
    Ok(Some(model.into()))
}

pub async fn delete(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    relation_id: Uuid,
) -> Result<bool, DbErr> {
    let result = relation::Entity::delete_many()
        .filter(relation::Column::TenantId.eq(tenant_id))
        .filter(relation::Column::Id.eq(relation_id))
        .exec(db)
        .await?;
    Ok(result.rows_affected > 0)
}

fn validate_update(mut input: UpdateRelation) -> Result<UpdateRelation, &'static str> {
    if let Some(kind) = &mut input.kind {
        *kind = kind.trim().to_owned();
        if kind.is_empty() || kind.chars().count() > 100 {
            return Err("kind must be between 1 and 100 characters");
        }
    }
    if input.kind.is_none() && input.plane.is_none() {
        return Err("at least one of kind or plane must be supplied");
    }
    Ok(input)
}

#[cfg(test)]
mod tests {
    use super::{CreateRelation, RelationPlane, validate};

    #[test]
    fn trims_relation_kind() {
        let relation = validate(CreateRelation {
            source_resource_id: uuid::Uuid::new_v4(),
            target_resource_id: uuid::Uuid::new_v4(),
            kind: " connected_to ".into(),
            plane: RelationPlane::Physical,
        })
        .unwrap();
        assert_eq!(relation.kind, "connected_to");
    }
}
