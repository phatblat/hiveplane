use std::{collections::BTreeMap, sync::Arc};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use serde::Deserialize;
use serde_json::{Value, json};
use time::OffsetDateTime;

use crate::{
    auth::current_owner::CurrentOwner,
    db::{
        models::NewAuditEvent,
        repo::RepoError,
        types::{AuditActorType, AuditEventType, AuditOutcome},
    },
    error::{ApiError, ValidationErrorDetail},
    resources::{
        DesiredResourceCollectionResponse, DesiredResourceInput, DesiredResourceResponse,
        ManagedResourceIdentity, ManagedResourceKind, ManagedResourceSpec,
        ResourceValidationContext, validate_desired_resource,
    },
    state::AppState,
};

#[derive(Debug, Deserialize)]
struct CreateDesiredResourceRequest {
    namespace: String,
    name: String,
    spec: Value,
}

#[derive(Debug, Deserialize)]
struct UpdateDesiredResourceRequest {
    spec: Value,
}

#[derive(Debug, Deserialize)]
struct ResourcePath {
    namespace: String,
    name: String,
}

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .merge(kind_router(ManagedResourceKind::Agent, "/agents"))
        .merge(kind_router(ManagedResourceKind::AgentTask, "/agent-tasks"))
}

fn kind_router(kind: ManagedResourceKind, base_path: &'static str) -> Router<Arc<AppState>> {
    Router::new()
        .route(
            base_path,
            get(move |state, owner| list_resources(kind, state, owner))
                .post(move |state, owner, payload| create_resource(kind, state, owner, payload)),
        )
        .route(
            &format!("{base_path}/{{namespace}}/{{name}}"),
            get(move |state, owner, path| get_resource(kind, state, owner, path))
                .put(move |state, owner, path, payload| {
                    update_resource(kind, state, owner, path, payload)
                })
                .delete(move |state, owner, path| delete_resource(kind, state, owner, path)),
        )
}

async fn list_resources(
    kind: ManagedResourceKind,
    State(state): State<Arc<AppState>>,
    current_owner: CurrentOwner,
) -> Result<Json<DesiredResourceCollectionResponse>, ApiError> {
    let resources = state
        .db
        .list_desired_resources(current_owner.company_id, Some(kind))
        .await
        .map_err(map_repo_error)?;

    Ok(Json(DesiredResourceCollectionResponse::new(
        resources
            .into_iter()
            .map(DesiredResourceResponse::from)
            .collect(),
    )))
}

async fn get_resource(
    kind: ManagedResourceKind,
    State(state): State<Arc<AppState>>,
    current_owner: CurrentOwner,
    Path(path): Path<ResourcePath>,
) -> Result<Json<DesiredResourceResponse>, ApiError> {
    let identity = identity_from_parts(kind, path.namespace, path.name)?;
    let Some(resource) = state
        .db
        .desired_resource_by_identity(current_owner.company_id, &identity)
        .await
        .map_err(map_repo_error)?
    else {
        return Err(ApiError::NotFound);
    };

    Ok(Json(resource.into()))
}

async fn create_resource(
    kind: ManagedResourceKind,
    State(state): State<Arc<AppState>>,
    current_owner: CurrentOwner,
    Json(payload): Json<CreateDesiredResourceRequest>,
) -> Result<(StatusCode, Json<DesiredResourceResponse>), ApiError> {
    let identity = identity_from_parts(kind, payload.namespace, payload.name)?;
    if state
        .db
        .desired_resource_by_identity(current_owner.company_id, &identity)
        .await
        .map_err(map_repo_error)?
        .is_some()
    {
        return Err(ApiError::Conflict(format!(
            "{} `{}` already exists in namespace `{}`",
            kind, identity.name, identity.namespace
        )));
    }

    let resource = persist_validated_resource(
        state.clone(),
        current_owner.company_id,
        desired_resource_input_for_owner(identity, payload.spec, &current_owner),
    )
    .await?;
    append_owner_audit_event(
        &state,
        &current_owner,
        AuditEventType::OwnerResourceWrite,
        &resource.identity,
        resource.desired_revision,
        json!({ "managedResourceAction": "create" }),
    )
    .await?;

    Ok((StatusCode::CREATED, Json(resource.into())))
}

async fn update_resource(
    kind: ManagedResourceKind,
    State(state): State<Arc<AppState>>,
    current_owner: CurrentOwner,
    Path(path): Path<ResourcePath>,
    Json(payload): Json<UpdateDesiredResourceRequest>,
) -> Result<Json<DesiredResourceResponse>, ApiError> {
    let identity = identity_from_parts(kind, path.namespace, path.name)?;
    let Some(_) = state
        .db
        .desired_resource_by_identity(current_owner.company_id, &identity)
        .await
        .map_err(map_repo_error)?
    else {
        return Err(ApiError::NotFound);
    };

    let resource = persist_validated_resource(
        state.clone(),
        current_owner.company_id,
        desired_resource_input_for_owner(identity, payload.spec, &current_owner),
    )
    .await?;
    append_owner_audit_event(
        &state,
        &current_owner,
        AuditEventType::OwnerResourceWrite,
        &resource.identity,
        resource.desired_revision,
        json!({ "managedResourceAction": "update" }),
    )
    .await?;

    Ok(Json(resource.into()))
}

fn desired_resource_input_for_owner(
    identity: ManagedResourceIdentity,
    spec: Value,
    current_owner: &CurrentOwner,
) -> DesiredResourceInput {
    let mut annotations = BTreeMap::new();
    if identity.kind == ManagedResourceKind::AgentTask {
        annotations.insert(
            "hiveplane.dev/requested-by".to_string(),
            current_owner.email.clone(),
        );
    }

    DesiredResourceInput::with_annotations(identity, spec, annotations)
}

async fn delete_resource(
    kind: ManagedResourceKind,
    State(state): State<Arc<AppState>>,
    current_owner: CurrentOwner,
    Path(path): Path<ResourcePath>,
) -> Result<Json<DesiredResourceResponse>, ApiError> {
    let identity = identity_from_parts(kind, path.namespace, path.name)?;
    let Some(resource) = state
        .db
        .mark_desired_resource_deleted(current_owner.company_id, &identity)
        .await
        .map_err(map_repo_error)?
    else {
        return Err(ApiError::NotFound);
    };
    append_owner_audit_event(
        &state,
        &current_owner,
        AuditEventType::OwnerResourceWrite,
        &resource.identity,
        resource.desired_revision,
        json!({ "managedResourceAction": "delete" }),
    )
    .await?;

    Ok(Json(resource.into()))
}

pub(crate) async fn persist_validated_resource(
    state: Arc<AppState>,
    company_id: uuid::Uuid,
    input: DesiredResourceInput,
) -> Result<crate::resources::DesiredResource, ApiError> {
    let annotations = input.annotations.clone();
    let active_resources = state
        .db
        .list_desired_resources(company_id, None)
        .await
        .map_err(map_repo_error)?;
    let context = ResourceValidationContext::from_resources(active_resources.iter());
    let mut validated = validate_desired_resource(input, &context)?;
    resolve_agent_catalog_refs(&state, company_id, &mut validated.spec).await?;
    let spec = validated.canonical_spec().map_err(|_| ApiError::Internal)?;

    state
        .db
        .upsert_desired_resource(
            company_id,
            DesiredResourceInput::with_annotations(validated.identity, spec, annotations),
        )
        .await
        .map_err(map_repo_error)
}

async fn resolve_agent_catalog_refs(
    state: &Arc<AppState>,
    company_id: uuid::Uuid,
    spec: &mut ManagedResourceSpec,
) -> Result<(), ApiError> {
    let ManagedResourceSpec::Agent(agent_spec) = spec else {
        return Ok(());
    };
    let Some(model) = agent_spec.template.model.as_mut() else {
        return Ok(());
    };

    if let Some(profile_ref) = model
        .profile_ref
        .clone()
        .filter(|item| !item.trim().is_empty())
    {
        let profile = state
            .db
            .model_profile_by_name(company_id, profile_ref.trim())
            .await
            .map_err(map_repo_error)?
            .ok_or_else(|| {
                ApiError::validation(
                    "invalid Agent spec",
                    vec![ValidationErrorDetail::new(
                        "spec.template.model.profileRef",
                        "referenced model profile was not found",
                    )],
                )
            })?;
        model.provider = match profile.provider.as_str() {
            "openai" => hiveplane_core::types::agent::Provider::OpenAI,
            "anthropic" => hiveplane_core::types::agent::Provider::Anthropic,
            "google" => hiveplane_core::types::agent::Provider::Google,
            "ollama" => hiveplane_core::types::agent::Provider::Ollama,
            "omp" => hiveplane_core::types::agent::Provider::Omp,
            other => hiveplane_core::types::agent::Provider::Custom(other.to_string()),
        };
        model.name = profile.model_name;
        if model
            .secret_ref
            .as_ref()
            .is_none_or(|item| item.trim().is_empty())
        {
            model.secret_ref = profile.default_secret_ref;
        }
    }

    if let Some(secret_ref) = model
        .secret_ref
        .as_ref()
        .filter(|item| !item.trim().is_empty())
    {
        let exists = state
            .db
            .llm_secret_ref_by_name(company_id, secret_ref.trim())
            .await
            .map_err(map_repo_error)?
            .is_some();
        if !exists {
            return Err(ApiError::validation(
                "invalid Agent spec",
                vec![ValidationErrorDetail::new(
                    "spec.template.model.secretRef",
                    "referenced LLM secret ref was not found",
                )],
            ));
        }
    }

    Ok(())
}

fn identity_from_parts(
    kind: ManagedResourceKind,
    namespace: String,
    name: String,
) -> Result<ManagedResourceIdentity, ApiError> {
    Ok(ManagedResourceIdentity::new(
        kind,
        trim_non_empty(namespace, "namespace")?,
        trim_non_empty(name, "name")?,
    ))
}

fn trim_non_empty(value: String, field: &'static str) -> Result<String, ApiError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(ApiError::BadRequest(format!("{field} must not be empty")));
    }

    Ok(trimmed.to_string())
}

pub(crate) fn map_repo_error(error: RepoError) -> ApiError {
    match error {
        RepoError::Conflict(message) => ApiError::Conflict(message.to_string()),
        RepoError::Credential(_) | RepoError::Serialization(_) | RepoError::Sqlx(_) => {
            ApiError::Internal
        }
    }
}

pub(crate) async fn append_owner_audit_event(
    state: &Arc<AppState>,
    current_owner: &CurrentOwner,
    event_type: AuditEventType,
    identity: &ManagedResourceIdentity,
    desired_revision: i64,
    details: Value,
) -> Result<(), ApiError> {
    let payload_json = match details {
        Value::Object(mut details) => {
            details.insert("desiredRevision".to_string(), json!(desired_revision));
            Value::Object(details)
        }
        other => json!({
            "desiredRevision": desired_revision,
            "details": other,
        }),
    };
    state
        .db
        .append_audit_event(
            current_owner.company_id,
            NewAuditEvent {
                actor_type: AuditActorType::Owner,
                actor_id: Some(current_owner.user_id.to_string()),
                event_type,
                outcome: AuditOutcome::Success,
                target_kind: identity.kind.as_str().to_string(),
                target_namespace: Some(identity.namespace.clone()),
                target_name: Some(identity.name.clone()),
                payload_json,
                occurred_at: OffsetDateTime::now_utc(),
            },
        )
        .await
        .map(|_| ())
        .map_err(map_repo_error)
}
