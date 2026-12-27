use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router};

use aiostreams_core::constants::{AIOSTREAMS_VERSION, INTERNAL_SECRET_HEADER};
use aiostreams_core::presets::PresetManager;
use aiostreams_core::{
    ApiError, ErrorCode, Manifest, ManifestBehaviorHints, ManifestResource, StreamResponse,
    StrictManifestResource, GLOBAL_CONFIG,
};

use crate::state::{AppState, ServerError};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/{name}/manifest.json", get(builtin_manifest))
        .route("/{name}/stream/{media_type}/{id_json}", get(builtin_stream))
}

fn check_internal_secret(headers: &HeaderMap) -> Result<(), ServerError> {
    let provided = headers
        .get(INTERNAL_SECRET_HEADER)
        .and_then(|v| v.to_str().ok());
    if provided != Some(GLOBAL_CONFIG.internal_secret.as_str()) {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Internal builtin endpoint requires X-AIOStreams-Internal-Secret",
        )));
    }
    Ok(())
}

async fn builtin_manifest(
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Json<Manifest>, ServerError> {
    check_internal_secret(&headers)?;
    let preset_id = match name.as_str() {
        "easynews" => "easynews-search",
        other => other,
    };
    let meta = PresetManager::get(preset_id).ok_or_else(|| {
        ApiError::with_message(ErrorCode::BadRequest, format!("Unknown builtin '{name}'"))
    })?;

    Ok(Json(Manifest {
        id: format!("com.aiostreams.rs.builtin.{name}"),
        name: meta.name.to_string(),
        description: Some(meta.description.to_string()),
        version: AIOSTREAMS_VERSION.to_string(),
        types: vec!["movie".to_string(), "series".to_string()],
        id_prefixes: Some(vec!["tt".to_string(), "kitsu:".to_string(), "mal:".to_string()]),
        resources: vec![ManifestResource::Detailed(StrictManifestResource {
            name: "stream".to_string(),
            types: vec!["movie".to_string(), "series".to_string()],
            id_prefixes: None,
        })],
        catalogs: Vec::new(),
        addon_catalogs: None,
        background: None,
        logo: None,
        contact_email: None,
        behavior_hints: Some(ManifestBehaviorHints {
            configurable: Some(false),
            ..Default::default()
        }),
    }))
}

async fn builtin_stream(
    State(_state): State<AppState>,
    headers: HeaderMap,
    Path((name, _media_type, _id_json)): Path<(String, String, String)>,
) -> Result<Json<StreamResponse>, ServerError> {
    check_internal_secret(&headers)?;
    let preset_id = match name.as_str() {
        "easynews" => "easynews-search",
        other => other,
    };
    if PresetManager::get(preset_id).is_none() {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            format!("Unknown builtin '{name}'"),
        )));
    }
    Ok(Json(StreamResponse {
        streams: Vec::new(),
    }))
}
