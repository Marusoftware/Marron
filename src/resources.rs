use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseConnection, DbErr, EntityTrait, QueryFilter, QueryOrder,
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

pub async fn create(db: &DatabaseConnection, input: CreateResource) -> Result<Resource, DbErr> {
    let tenant = tenant::Entity::find()
        .filter(tenant::Column::Slug.eq("default"))
        .one(db)
        .await?
        .ok_or_else(|| DbErr::RecordNotFound("default tenant".into()))?;

    let now = Utc::now();
    let model = resource::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant.id),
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

pub async fn list(db: &DatabaseConnection, limit: u64) -> Result<Vec<Resource>, DbErr> {
    let tenant_id = tenant::Entity::find()
        .select_only()
        .column(tenant::Column::Id)
        .filter(tenant::Column::Slug.eq("default"))
        .into_tuple::<Uuid>()
        .one(db)
        .await?
        .ok_or_else(|| DbErr::RecordNotFound("default tenant".into()))?;

    let models = resource::Entity::find()
        .filter(resource::Column::TenantId.eq(tenant_id))
        .order_by_desc(resource::Column::CreatedAt)
        .order_by_asc(resource::Column::Id)
        .limit(limit)
        .all(db)
        .await?;

    Ok(models.into_iter().map(Into::into).collect())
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
