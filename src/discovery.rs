//! Read-only discovery ingestion and explicit candidate registration.
//!
//! This module records observations without mutating managed Resource or
//! Relation identity. A candidate becomes a managed Resource only through the
//! explicit `register_candidate` operation.

use chrono::{DateTime, Duration, Utc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DbErr, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, Set, sea_query::Expr,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::entities::{discovery_candidate, discovery_source, observed_state};
use crate::resources::{self, CreateResource};

const MAX_FACTS_BYTES: usize = 64 * 1024;
const MAX_FRESHNESS_SECONDS: i32 = 30 * 24 * 60 * 60;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSource {
    pub name: String,
    pub driver: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestObservation {
    pub external_id: String,
    pub kind: String,
    pub name: String,
    pub observed_at: DateTime<Utc>,
    pub freshness_seconds: i32,
    pub payload_version: String,
    pub facts: Value,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterCandidate {
    pub kind: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Source {
    pub id: Uuid,
    pub name: String,
    pub driver: String,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct Candidate {
    pub id: Uuid,
    pub source_id: Uuid,
    pub external_id: String,
    pub kind: String,
    pub name: String,
    pub first_seen_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub registered_resource_id: Option<Uuid>,
}

#[derive(Debug, Serialize)]
pub struct Observation {
    pub id: Uuid,
    pub candidate_id: Uuid,
    pub resource_id: Option<Uuid>,
    pub observed_at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub freshness_seconds: i32,
    pub payload_version: String,
    pub fresh: bool,
    pub facts: Value,
}

#[derive(Debug)]
pub enum DiscoveryError {
    Invalid(&'static str),
    MissingSource,
    MissingCandidate,
    SourceDisabled,
    AlreadyRegistered,
    Database(DbErr),
}

impl From<DbErr> for DiscoveryError {
    fn from(error: DbErr) -> Self {
        Self::Database(error)
    }
}

impl From<discovery_source::Model> for Source {
    fn from(model: discovery_source::Model) -> Self {
        Self {
            id: model.id,
            name: model.name,
            driver: model.driver,
            enabled: model.enabled,
            created_at: model.created_at,
            updated_at: model.updated_at,
        }
    }
}

impl From<discovery_candidate::Model> for Candidate {
    fn from(model: discovery_candidate::Model) -> Self {
        Self {
            id: model.id,
            source_id: model.source_id,
            external_id: model.external_id,
            kind: model.kind,
            name: model.name,
            first_seen_at: model.first_seen_at,
            last_seen_at: model.last_seen_at,
            registered_resource_id: model.registered_resource_id,
        }
    }
}

impl From<observed_state::Model> for Observation {
    fn from(model: observed_state::Model) -> Self {
        let fresh =
            model.observed_at + Duration::seconds(model.freshness_seconds as i64) >= Utc::now();
        Self {
            id: model.id,
            candidate_id: model.candidate_id,
            resource_id: None,
            observed_at: model.observed_at,
            received_at: model.received_at,
            freshness_seconds: model.freshness_seconds,
            payload_version: model.payload_version,
            fresh,
            facts: model.facts,
        }
    }
}

pub async fn create_source(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    principal_id: Uuid,
    input: CreateSource,
) -> Result<Source, DiscoveryError> {
    let input = validate_source(input)?;
    let now = Utc::now();
    let model = discovery_source::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        name: Set(input.name),
        driver: Set(input.driver),
        enabled: Set(true),
        created_by_principal_id: Set(principal_id),
        created_at: Set(now),
        updated_at: Set(now),
    }
    .insert(db)
    .await?;
    Ok(model.into())
}

pub async fn list_sources(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<Source>, DbErr> {
    let models = discovery_source::Entity::find()
        .filter(discovery_source::Column::TenantId.eq(tenant_id))
        .order_by_asc(discovery_source::Column::Name)
        .limit(limit.min(500))
        .all(db)
        .await?;
    Ok(models.into_iter().map(Into::into).collect())
}

pub async fn ingest_observation(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    source_id: Uuid,
    input: IngestObservation,
) -> Result<(Candidate, Observation), DiscoveryError> {
    let input = validate_observation(input)?;
    let Some(source) = discovery_source::Entity::find_by_id(source_id)
        .filter(discovery_source::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
    else {
        return Err(DiscoveryError::MissingSource);
    };
    if !source.enabled {
        return Err(DiscoveryError::SourceDisabled);
    }

    let existing = discovery_candidate::Entity::find()
        .filter(discovery_candidate::Column::TenantId.eq(tenant_id))
        .filter(discovery_candidate::Column::SourceId.eq(source_id))
        .filter(discovery_candidate::Column::ExternalId.eq(input.external_id.clone()))
        .one(db)
        .await?;
    let candidate = if let Some(existing) = existing {
        let mut active: discovery_candidate::ActiveModel = existing.clone().into();
        if input.observed_at >= existing.last_seen_at {
            active.kind = Set(input.kind.clone());
            active.name = Set(input.name.clone());
            active.last_seen_at = Set(input.observed_at);
            active.candidate_data = Set(input.facts.clone());
            active.updated_at = Set(Utc::now());
        } else if input.observed_at < existing.first_seen_at {
            active.first_seen_at = Set(input.observed_at);
            active.updated_at = Set(Utc::now());
        }
        active.update(db).await?
    } else {
        let now = Utc::now();
        discovery_candidate::ActiveModel {
            id: Set(Uuid::new_v4()),
            tenant_id: Set(tenant_id),
            source_id: Set(source_id),
            external_id: Set(input.external_id.clone()),
            kind: Set(input.kind.clone()),
            name: Set(input.name.clone()),
            first_seen_at: Set(input.observed_at),
            last_seen_at: Set(input.observed_at),
            candidate_data: Set(input.facts.clone()),
            registered_resource_id: Set(None),
            created_at: Set(now),
            updated_at: Set(now),
        }
        .insert(db)
        .await?
    };

    let now = Utc::now();
    let observation = observed_state::ActiveModel {
        id: Set(Uuid::new_v4()),
        tenant_id: Set(tenant_id),
        candidate_id: Set(candidate.id),
        observed_at: Set(input.observed_at),
        received_at: Set(now),
        freshness_seconds: Set(input.freshness_seconds),
        payload_version: Set(input.payload_version),
        facts: Set(input.facts),
        created_at: Set(now),
    }
    .insert(db)
    .await?;

    let mut observation: Observation = observation.into();
    observation.resource_id = candidate.registered_resource_id;
    Ok((candidate.into(), observation))
}

pub async fn list_candidates(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    limit: u64,
) -> Result<Vec<Candidate>, DbErr> {
    let models = discovery_candidate::Entity::find()
        .filter(discovery_candidate::Column::TenantId.eq(tenant_id))
        .order_by_desc(discovery_candidate::Column::LastSeenAt)
        .limit(limit.min(500))
        .all(db)
        .await?;
    Ok(models.into_iter().map(Into::into).collect())
}

pub async fn list_observations(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    candidate_id: Uuid,
    limit: u64,
) -> Result<Vec<Observation>, DiscoveryError> {
    let candidate = discovery_candidate::Entity::find_by_id(candidate_id)
        .filter(discovery_candidate::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?;
    let Some(candidate) = candidate else {
        return Err(DiscoveryError::MissingCandidate);
    };
    let models = observed_state::Entity::find()
        .filter(observed_state::Column::TenantId.eq(tenant_id))
        .filter(observed_state::Column::CandidateId.eq(candidate_id))
        .order_by_desc(observed_state::Column::ReceivedAt)
        .limit(limit.min(500))
        .all(db)
        .await?;
    Ok(models
        .into_iter()
        .map(|model| {
            let mut observation: Observation = model.into();
            observation.resource_id = candidate.registered_resource_id;
            observation
        })
        .collect())
}

pub async fn register_candidate(
    db: &impl ConnectionTrait,
    tenant_id: Uuid,
    candidate_id: Uuid,
    input: RegisterCandidate,
) -> Result<resources::Resource, DiscoveryError> {
    let Some(candidate) = discovery_candidate::Entity::find_by_id(candidate_id)
        .filter(discovery_candidate::Column::TenantId.eq(tenant_id))
        .one(db)
        .await?
    else {
        return Err(DiscoveryError::MissingCandidate);
    };
    if candidate.registered_resource_id.is_some() {
        return Err(DiscoveryError::AlreadyRegistered);
    }
    let resource_input = resources::validate(CreateResource {
        kind: input.kind.unwrap_or(candidate.kind.clone()),
        name: input.name.unwrap_or(candidate.name.clone()),
    })
    .map_err(DiscoveryError::Invalid)?;
    let resource = resources::create(db, tenant_id, resource_input)
        .await
        .map_err(DiscoveryError::Database)?;
    let update = discovery_candidate::Entity::update_many()
        .col_expr(
            discovery_candidate::Column::RegisteredResourceId,
            Expr::value(resource.id),
        )
        .col_expr(
            discovery_candidate::Column::UpdatedAt,
            Expr::value(Utc::now()),
        )
        .filter(discovery_candidate::Column::TenantId.eq(tenant_id))
        .filter(discovery_candidate::Column::Id.eq(candidate_id))
        .filter(discovery_candidate::Column::RegisteredResourceId.is_null())
        .exec(db)
        .await?;
    if update.rows_affected != 1 {
        return Err(DiscoveryError::AlreadyRegistered);
    }
    Ok(resource)
}

fn validate_source(mut input: CreateSource) -> Result<CreateSource, DiscoveryError> {
    input.name = input.name.trim().to_owned();
    input.driver = input.driver.trim().to_owned();
    if input.name.is_empty() || input.name.chars().count() > 255 {
        return Err(DiscoveryError::Invalid(
            "source name is required (up to 255 characters)",
        ));
    }
    if input.driver.is_empty() || input.driver.chars().count() > 100 {
        return Err(DiscoveryError::Invalid(
            "driver is required (up to 100 characters)",
        ));
    }
    Ok(input)
}

fn validate_observation(mut input: IngestObservation) -> Result<IngestObservation, DiscoveryError> {
    input.external_id = input.external_id.trim().to_owned();
    input.kind = input.kind.trim().to_owned();
    input.name = input.name.trim().to_owned();
    input.payload_version = input.payload_version.trim().to_owned();
    if input.external_id.is_empty() || input.external_id.chars().count() > 512 {
        return Err(DiscoveryError::Invalid(
            "external_id is required (up to 512 characters)",
        ));
    }
    if input.kind.is_empty() || input.kind.chars().count() > 100 {
        return Err(DiscoveryError::Invalid(
            "kind is required (up to 100 characters)",
        ));
    }
    if input.name.is_empty() || input.name.chars().count() > 255 {
        return Err(DiscoveryError::Invalid(
            "name is required (up to 255 characters)",
        ));
    }
    if input.payload_version.is_empty() || input.payload_version.chars().count() > 100 {
        return Err(DiscoveryError::Invalid(
            "payload_version is required (up to 100 characters)",
        ));
    }
    if !(1..=MAX_FRESHNESS_SECONDS).contains(&input.freshness_seconds) {
        return Err(DiscoveryError::Invalid(
            "freshness_seconds must be between 1 and 2592000",
        ));
    }
    if !input.facts.is_object() {
        return Err(DiscoveryError::Invalid("facts must be a JSON object"));
    }
    if serde_json::to_vec(&input.facts).map_or(true, |json| json.len() > MAX_FACTS_BYTES) {
        return Err(DiscoveryError::Invalid("facts must be at most 65536 bytes"));
    }
    if input.observed_at > Utc::now() + Duration::minutes(5) {
        return Err(DiscoveryError::Invalid(
            "observed_at cannot be more than five minutes in the future",
        ));
    }
    Ok(input)
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, Utc};
    use serde_json::json;

    use super::{CreateSource, IngestObservation, validate_observation, validate_source};

    #[test]
    fn validates_source_names_and_observation_payloads() {
        let source = validate_source(CreateSource {
            name: "  Site SNMP  ".into(),
            driver: " snmp ".into(),
        })
        .unwrap();
        assert_eq!(source.name, "Site SNMP");
        assert_eq!(source.driver, "snmp");

        let observation = validate_observation(IngestObservation {
            external_id: " device-1 ".into(),
            kind: " server ".into(),
            name: " host-01 ".into(),
            observed_at: Utc::now(),
            freshness_seconds: 60,
            payload_version: " 1 ".into(),
            facts: json!({ "addresses": ["192.0.2.10"] }),
        })
        .unwrap();
        assert_eq!(observation.external_id, "device-1");
        assert_eq!(observation.kind, "server");

        let future = validate_observation(IngestObservation {
            external_id: "device-2".into(),
            kind: "server".into(),
            name: "host-02".into(),
            observed_at: Utc::now() + Duration::minutes(6),
            freshness_seconds: 60,
            payload_version: "1".into(),
            facts: json!({}),
        });
        assert!(future.is_err());
    }
}
