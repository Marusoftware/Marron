use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

#[derive(Debug, Serialize, FromRow)]
pub struct Resource {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub kind: String,
    pub name: String,
    pub lifecycle: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateResource {
    pub kind: String,
    pub name: String,
}

pub async fn create(pool: &PgPool, input: CreateResource) -> Result<Resource, sqlx::Error> {
    sqlx::query_as::<_, Resource>(
        r#"
        INSERT INTO resources (tenant_id, kind, name)
        SELECT id, $1, $2 FROM tenants WHERE slug = 'default'
        RETURNING id, tenant_id, kind, name, lifecycle, created_at, updated_at
        "#,
    )
    .bind(input.kind)
    .bind(input.name)
    .fetch_one(pool)
    .await
}

pub async fn list(pool: &PgPool, limit: i64) -> Result<Vec<Resource>, sqlx::Error> {
    sqlx::query_as::<_, Resource>(
        r#"
        SELECT id, tenant_id, kind, name, lifecycle, created_at, updated_at
        FROM resources
        WHERE tenant_id = (SELECT id FROM tenants WHERE slug = 'default')
        ORDER BY created_at DESC, id
        LIMIT $1
        "#,
    )
    .bind(limit)
    .fetch_all(pool)
    .await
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
