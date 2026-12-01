use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DbErr, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, Set,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::entities::{resource, tenant};

#[derive(Debug, Serialize)]
pub struct Resource {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub kind: String,
    pub name: String,
    pub lifecycle: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<resource::Model> for Resource {
    fn from(model: resource::Model) -> Self {
        Self {
            id: model.id,
            tenant_id: model.tenant_id,
            kind: model.kind,
            name: model.name,
            lifecycle: model.lifecycle,
            created_at: model.created_at,
            updated_at: model.updated_at,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateResource {
    pub kind: String,
    pub name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateResource {
    pub kind: Option<String>,
    pub name: Option<String>,
}

pub async fn create(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateResource,
) -> Result<Resource, DbErr> {
    if tenant::Entity::find_by_id(tenant_id)
        .one(db)
        .await?
        .is_none()
    {
        return Err(DbErr::RecordNotFound("tenant".into()));
    }

    let now = Utc::now();
    let model = resource::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        kind: Set(input.kind),
        name: Set(input.name),
        lifecycle: Set("registered".into()),
        created_at: Set(now),
        updated_at: Set(now),
    }
    .insert(db)
    .await?;

    Ok(model.into())
}

pub async fn list(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<Resource>, DbErr> {
    let models = resource::Entity::find()
        .filter(resource::Column::TenantId.eq(tenant_id))
        .order_by_desc(resource::Column::CreatedAt)
        .order_by_asc(resource::Column::Id)
        .limit(limit)
        .all(db)
        .await?;

    Ok(models.into_iter().map(Into::into).collect())
}

pub async fn get(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
) -> Result<Option<Resource>, DbErr> {
    Ok(resource::Entity::find_by_id(resource_id)
        .filter(resource::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
        .map(Into::into))
}

pub async fn update(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
    input: UpdateResource,
) -> Result<Option<Resource>, DbErr> {
    let input = validate_update(input).map_err(|message| DbErr::Custom(message.into()))?;
    let Some(model) = resource::Entity::find_by_id(resource_id)
        .filter(resource::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
    else {
        return Ok(None);
    };
    let mut active: resource::ActiveModel = model.into();
    if let Some(kind) = input.kind {
        active.kind = Set(kind);
    }
    if let Some(name) = input.name {
        active.name = Set(name);
    }
    active.updated_at = Set(Utc::now());
    Ok(Some(active.update(db).await?.into()))
}

pub async fn delete(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    resource_id: Uuid,
) -> Result<bool, DbErr> {
    let result = resource::Entity::delete_many()
        .filter(resource::Column::TenantId.eq(tenant_id))
        .filter(resource::Column::Id.eq(resource_id))
        .exec(db)
        .await?;
    Ok(result.rows_affected > 0)
}

fn validate_update(mut input: UpdateResource) -> Result<UpdateResource, &'static str> {
    if let Some(kind) = &mut input.kind {
        *kind = kind.trim().to_owned();
        if kind.is_empty() || kind.chars().count() > 100 {
            return Err("kind must be between 1 and 100 characters");
        }
    }
    if let Some(name) = &mut input.name {
        *name = name.trim().to_owned();
        if name.is_empty() || name.chars().count() > 255 {
            return Err("name must be between 1 and 255 characters");
        }
    }
    if input.kind.is_none() && input.name.is_none() {
        return Err("at least one of kind or name must be supplied");
    }
    Ok(input)
}

pub fn validate(mut input: CreateResource) -> Result<CreateResource, &'static str> {
    input.kind = input.kind.trim().to_owned();
    input.name = input.name.trim().to_owned();
    if input.kind.is_empty()
        || input.name.is_empty()
        || input.kind.chars().count() > 100
        || input.name.chars().count() > 255
    {
        return Err("kind and name are required (kind up to 100, name up to 255 characters)");
    }
    Ok(input)
}

#[cfg(test)]
mod tests {
    use super::{CreateResource, validate};

    #[test]
    fn trims_resource_identity_fields() {
        let resource = validate(CreateResource {
            kind: " server ".into(),
            name: " host-01 ".into(),
        })
        .unwrap();

        assert_eq!(resource.kind, "server");
        assert_eq!(resource.name, "host-01");
    }

    #[test]
    fn rejects_blank_resource_identity_fields() {
        let result = validate(CreateResource {
            kind: "   ".into(),
            name: "host-01".into(),
        });

        assert!(result.is_err());
    }
}
