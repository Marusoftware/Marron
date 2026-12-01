//! Tenant-scoped map persistence.
//!
//! Maps and views are presentation metadata over the shared Resource and Relation
//! registries. A layout item only records a Resource's placement in one view; it
//! never creates a per-map copy of a Resource or Relation.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DbErr, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, Set, sea_query::OnConflict,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::entities::{relation, resource};

const MAX_LIST_LIMIT: u64 = 100;
const MAX_GRAPH_RESOURCES: u64 = 1_000;
const MAX_GRAPH_RELATIONS: u64 = 2_000;

mod map {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "maps")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: Uuid,
        pub tenant_id: Uuid,
        pub name: String,
        pub description: Option<String>,
        pub created_at: DateTimeUtc,
        pub updated_at: DateTimeUtc,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod map_view {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "map_views")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: Uuid,
        pub tenant_id: Uuid,
        pub map_id: Uuid,
        pub name: String,
        pub kind: String,
        pub created_at: DateTimeUtc,
        pub updated_at: DateTimeUtc,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

mod layout_item {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "map_view_layout_items")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub map_view_id: Uuid,
        #[sea_orm(primary_key, auto_increment = false)]
        pub resource_id: Uuid,
        pub tenant_id: Uuid,
        pub x: f64,
        pub y: f64,
        pub pinned: bool,
        pub created_at: DateTimeUtc,
        pub updated_at: DateTimeUtc,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateMap {
    pub name: String,
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateView {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpsertLayoutItem {
    pub resource_id: Uuid,
    pub x: f64,
    pub y: f64,
    pub pinned: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct GraphLimits {
    pub resource_limit: u64,
    pub relation_limit: u64,
}

impl Default for GraphLimits {
    fn default() -> Self {
        Self {
            resource_limit: MAX_GRAPH_RESOURCES,
            relation_limit: MAX_GRAPH_RELATIONS,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Map {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct View {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub map_id: Uuid,
    pub name: String,
    pub kind: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LayoutItem {
    pub resource_id: Uuid,
    pub x: f64,
    pub y: f64,
    pub pinned: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct GraphResource {
    pub id: Uuid,
    pub kind: String,
    pub name: String,
    pub lifecycle: String,
    pub placement: Option<LayoutItem>,
}

#[derive(Debug, Serialize)]
pub struct GraphRelation {
    pub id: Uuid,
    pub source_resource_id: Uuid,
    pub target_resource_id: Uuid,
    pub kind: String,
    pub plane: String,
}

#[derive(Debug, Serialize)]
pub struct Graph {
    pub map_id: Uuid,
    pub view_id: Uuid,
    pub resources: Vec<GraphResource>,
    pub relations: Vec<GraphRelation>,
}

#[derive(Debug)]
pub enum MapError {
    Invalid(&'static str),
    MissingMap,
    MissingView,
    MissingResource,
    Database(DbErr),
}

impl From<DbErr> for MapError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

impl From<map::Model> for Map {
    fn from(model: map::Model) -> Self {
        Self {
            id: model.id,
            tenant_id: model.tenant_id,
            name: model.name,
            description: model.description,
            created_at: model.created_at,
            updated_at: model.updated_at,
        }
    }
}

impl From<map_view::Model> for View {
    fn from(model: map_view::Model) -> Self {
        Self {
            id: model.id,
            tenant_id: model.tenant_id,
            map_id: model.map_id,
            name: model.name,
            kind: model.kind,
            created_at: model.created_at,
            updated_at: model.updated_at,
        }
    }
}

impl From<layout_item::Model> for LayoutItem {
    fn from(model: layout_item::Model) -> Self {
        Self {
            resource_id: model.resource_id,
            x: model.x,
            y: model.y,
            pinned: model.pinned,
            created_at: model.created_at,
            updated_at: model.updated_at,
        }
    }
}

pub fn validate_map(mut input: CreateMap) -> Result<CreateMap, &'static str> {
    input.name = input.name.trim().to_owned();
    input.description = input
        .description
        .map(|description| description.trim().to_owned())
        .filter(|description| !description.is_empty());
    if input.name.is_empty() || input.name.chars().count() > 255 {
        return Err("map name is required (up to 255 characters)");
    }
    if input
        .description
        .as_ref()
        .is_some_and(|description| description.chars().count() > 2_000)
    {
        return Err("map description must be at most 2000 characters");
    }
    Ok(input)
}

pub fn validate_view(mut input: CreateView) -> Result<CreateView, &'static str> {
    input.name = input.name.trim().to_owned();
    input.kind = input.kind.trim().to_owned();
    if input.name.is_empty() || input.name.chars().count() > 255 {
        return Err("view name is required (up to 255 characters)");
    }
    if input.kind.is_empty() || input.kind.chars().count() > 100 {
        return Err("view kind is required (up to 100 characters)");
    }
    Ok(input)
}

pub fn validate_layout_item(input: UpsertLayoutItem) -> Result<UpsertLayoutItem, &'static str> {
    if !input.x.is_finite() || !input.y.is_finite() {
        return Err("layout coordinates must be finite");
    }
    Ok(input)
}

pub fn validate_graph_limits(limits: GraphLimits) -> Result<GraphLimits, &'static str> {
    if limits.resource_limit == 0 || limits.resource_limit > MAX_GRAPH_RESOURCES {
        return Err("resource limit must be between 1 and 1000");
    }
    if limits.relation_limit == 0 || limits.relation_limit > MAX_GRAPH_RELATIONS {
        return Err("relation limit must be between 1 and 2000");
    }
    Ok(limits)
}

pub async fn create_map(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    input: CreateMap,
) -> Result<Map, MapError> {
    let input = validate_map(input).map_err(MapError::Invalid)?;
    let now = Utc::now();
    let model = map::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        name: Set(input.name),
        description: Set(input.description),
        created_at: Set(now),
        updated_at: Set(now),
    }
    .insert(db)
    .await?;
    Ok(model.into())
}

pub async fn list_maps(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<Map>, DbErr> {
    let models = map::Entity::find()
        .filter(map::Column::TenantId.eq(tenant_id))
        .order_by_desc(map::Column::CreatedAt)
        .order_by_asc(map::Column::Id)
        .limit(limit.min(MAX_LIST_LIMIT))
        .all(db)
        .await?;
    Ok(models.into_iter().map(Into::into).collect())
}

pub async fn create_view(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    map_id: Uuid,
    input: CreateView,
) -> Result<View, MapError> {
    let input = validate_view(input).map_err(MapError::Invalid)?;
    ensure_map(db, tenant_id, map_id).await?;

    let now = Utc::now();
    let model = map_view::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        map_id: Set(map_id),
        name: Set(input.name),
        kind: Set(input.kind),
        created_at: Set(now),
        updated_at: Set(now),
    }
    .insert(db)
    .await?;
    Ok(model.into())
}

pub async fn list_views(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    map_id: Uuid,
    limit: u64,
) -> Result<Vec<View>, MapError> {
    ensure_map(db, tenant_id, map_id).await?;
    let models = map_view::Entity::find()
        .filter(map_view::Column::TenantId.eq(tenant_id))
        .filter(map_view::Column::MapId.eq(map_id))
        .order_by_desc(map_view::Column::CreatedAt)
        .order_by_asc(map_view::Column::Id)
        .limit(limit.min(MAX_LIST_LIMIT))
        .all(db)
        .await?;
    Ok(models.into_iter().map(Into::into).collect())
}

pub async fn upsert_layout_item(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    view_id: Uuid,
    input: UpsertLayoutItem,
) -> Result<LayoutItem, MapError> {
    let input = validate_layout_item(input).map_err(MapError::Invalid)?;
    ensure_view(db, tenant_id, view_id).await?;
    if resource::Entity::find()
        .filter(resource::Column::TenantId.eq(tenant_id))
        .filter(resource::Column::Id.eq(input.resource_id))
        .one(db)
        .await?
        .is_none()
    {
        return Err(MapError::MissingResource);
    }

    let now = Utc::now();
    let on_conflict = OnConflict::columns([
        layout_item::Column::MapViewId,
        layout_item::Column::ResourceId,
    ])
    .update_columns([
        layout_item::Column::X,
        layout_item::Column::Y,
        layout_item::Column::Pinned,
        layout_item::Column::UpdatedAt,
    ])
    .to_owned();
    layout_item::Entity::insert(layout_item::ActiveModel {
        map_view_id: Set(view_id),
        resource_id: Set(input.resource_id),
        tenant_id: Set(tenant_id),
        x: Set(input.x),
        y: Set(input.y),
        pinned: Set(input.pinned),
        created_at: Set(now),
        updated_at: Set(now),
    })
    .on_conflict(on_conflict)
    .exec(db)
    .await?;

    let model = layout_item::Entity::find()
        .filter(layout_item::Column::TenantId.eq(tenant_id))
        .filter(layout_item::Column::MapViewId.eq(view_id))
        .filter(layout_item::Column::ResourceId.eq(input.resource_id))
        .one(db)
        .await?
        .ok_or_else(|| MapError::Database(DbErr::RecordNotFound("layout item".into())))?;
    Ok(model.into())
}

pub async fn delete_layout_item(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    view_id: Uuid,
    resource_id: Uuid,
) -> Result<bool, MapError> {
    ensure_view(db, tenant_id, view_id).await?;
    let result = layout_item::Entity::delete_many()
        .filter(layout_item::Column::TenantId.eq(tenant_id))
        .filter(layout_item::Column::MapViewId.eq(view_id))
        .filter(layout_item::Column::ResourceId.eq(resource_id))
        .exec(db)
        .await?;
    Ok(result.rows_affected > 0)
}

pub async fn delete_view(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    map_id: Uuid,
    view_id: Uuid,
) -> Result<bool, MapError> {
    ensure_map(db, tenant_id, map_id).await?;
    let result = map_view::Entity::delete_many()
        .filter(map_view::Column::TenantId.eq(tenant_id))
        .filter(map_view::Column::MapId.eq(map_id))
        .filter(map_view::Column::Id.eq(view_id))
        .exec(db)
        .await?;
    Ok(result.rows_affected > 0)
}

pub async fn delete_map(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    map_id: Uuid,
) -> Result<bool, DbErr> {
    let result = map::Entity::delete_many()
        .filter(map::Column::TenantId.eq(tenant_id))
        .filter(map::Column::Id.eq(map_id))
        .exec(db)
        .await?;
    Ok(result.rows_affected > 0)
}

/// Returns the current tenant graph with placements from exactly one view.
///
/// Resources and Relations remain the authoritative shared records. Relations are
/// limited to the returned Resource set so a bounded response never exposes a
/// dangling edge.
pub async fn graph(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    map_id: Uuid,
    view_id: Uuid,
    limits: GraphLimits,
) -> Result<Graph, MapError> {
    let limits = validate_graph_limits(limits).map_err(MapError::Invalid)?;
    ensure_view_for_map(db, tenant_id, map_id, view_id).await?;

    let resources = resource::Entity::find()
        .filter(resource::Column::TenantId.eq(tenant_id))
        .order_by_asc(resource::Column::Name)
        .order_by_asc(resource::Column::Id)
        .limit(limits.resource_limit)
        .all(db)
        .await?;
    let resource_ids: Vec<Uuid> = resources.iter().map(|item| item.id).collect();
    let placements = if resource_ids.is_empty() {
        Vec::new()
    } else {
        layout_item::Entity::find()
            .filter(layout_item::Column::TenantId.eq(tenant_id))
            .filter(layout_item::Column::MapViewId.eq(view_id))
            .filter(layout_item::Column::ResourceId.is_in(resource_ids.clone()))
            .all(db)
            .await?
    };
    let placements: HashMap<Uuid, LayoutItem> = placements
        .into_iter()
        .map(|item| (item.resource_id, item.into()))
        .collect();

    let relations = if resource_ids.is_empty() {
        Vec::new()
    } else {
        relation::Entity::find()
            .filter(relation::Column::TenantId.eq(tenant_id))
            .filter(relation::Column::SourceResourceId.is_in(resource_ids.clone()))
            .filter(relation::Column::TargetResourceId.is_in(resource_ids))
            .order_by_asc(relation::Column::CreatedAt)
            .order_by_asc(relation::Column::Id)
            .limit(limits.relation_limit)
            .all(db)
            .await?
    };

    Ok(Graph {
        map_id,
        view_id,
        resources: resources
            .into_iter()
            .map(|item| GraphResource {
                id: item.id,
                kind: item.kind,
                name: item.name,
                lifecycle: item.lifecycle,
                placement: placements.get(&item.id).cloned(),
            })
            .collect(),
        relations: relations
            .into_iter()
            .map(|item| GraphRelation {
                id: item.id,
                source_resource_id: item.source_resource_id,
                target_resource_id: item.target_resource_id,
                kind: item.kind,
                plane: item.plane,
            })
            .collect(),
    })
}

async fn ensure_map(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    map_id: Uuid,
) -> Result<(), MapError> {
    if map::Entity::find()
        .filter(map::Column::TenantId.eq(tenant_id))
        .filter(map::Column::Id.eq(map_id))
        .one(db)
        .await?
        .is_some()
    {
        Ok(())
    } else {
        Err(MapError::MissingMap)
    }
}

async fn ensure_view(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    view_id: Uuid,
) -> Result<(), MapError> {
    if map_view::Entity::find()
        .filter(map_view::Column::TenantId.eq(tenant_id))
        .filter(map_view::Column::Id.eq(view_id))
        .one(db)
        .await?
        .is_some()
    {
        Ok(())
    } else {
        Err(MapError::MissingView)
    }
}

async fn ensure_view_for_map(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    map_id: Uuid,
    view_id: Uuid,
) -> Result<(), MapError> {
    ensure_map(db, tenant_id, map_id).await?;
    if map_view::Entity::find()
        .filter(map_view::Column::TenantId.eq(tenant_id))
        .filter(map_view::Column::MapId.eq(map_id))
        .filter(map_view::Column::Id.eq(view_id))
        .one(db)
        .await?
        .is_some()
    {
        Ok(())
    } else {
        Err(MapError::MissingView)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CreateMap, CreateView, GraphLimits, UpsertLayoutItem, validate_graph_limits,
        validate_layout_item, validate_map, validate_view,
    };

    #[test]
    fn trims_map_and_view_identity_fields() {
        let map = validate_map(CreateMap {
            name: " Physical estate ".into(),
            description: Some(" Rack and floor inventory ".into()),
        })
        .unwrap();
        let view = validate_view(CreateView {
            name: " Main rack ".into(),
            kind: " rack ".into(),
        })
        .unwrap();

        assert_eq!(map.name, "Physical estate");
        assert_eq!(map.description.as_deref(), Some("Rack and floor inventory"));
        assert_eq!(view.name, "Main rack");
        assert_eq!(view.kind, "rack");
    }

    #[test]
    fn blank_description_becomes_absent() {
        let map = validate_map(CreateMap {
            name: "Topology".into(),
            description: Some("   ".into()),
        })
        .unwrap();
        assert_eq!(map.description, None);
    }

    #[test]
    fn rejects_invalid_layout_coordinates_and_unbounded_graphs() {
        assert!(
            validate_layout_item(UpsertLayoutItem {
                resource_id: uuid::Uuid::new_v4(),
                x: f64::NAN,
                y: 0.0,
                pinned: false,
            })
            .is_err()
        );
        assert!(
            validate_graph_limits(GraphLimits {
                resource_limit: 1_001,
                relation_limit: 1,
            })
            .is_err()
        );
        assert!(
            validate_graph_limits(GraphLimits {
                resource_limit: 1,
                relation_limit: 2_001,
            })
            .is_err()
        );
    }
}
