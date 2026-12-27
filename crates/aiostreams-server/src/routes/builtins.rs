use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router};

use aiostreams_core::builtins::{
    build_builtin_manifest, decode_builtin_config, fetch_builtin_streams, normalize_builtin_slug,
    BuiltinAddonConfig,
};
use aiostreams_core::constants::INTERNAL_SECRET_HEADER;
use aiostreams_core::presets::PresetManager;
use aiostreams_core::{ApiError, ErrorCode, Manifest, StreamResponse, GLOBAL_CONFIG};

use crate::state::{AppState, ServerError};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/{name}/manifest.json", get(builtin_manifest_simple))
        .route(
            "/{name}/stream/{media_type}/{id_json}",
            get(builtin_stream_simple),
        )
        .route(
            "/{name}/{encoded_config}/manifest.json",
            get(builtin_manifest_configured),
        )
        .route(
            "/{name}/{encoded_config}/stream/{media_type}/{id_json}",
            get(builtin_stream_configured),
        )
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

fn ensure_builtin_exists(name: &str) -> Result<(), ServerError> {
    let preset_id = match normalize_builtin_slug(name) {
        "easynews" => "easynews-search",
        other => other,
    };
    if PresetManager::get(preset_id).is_none() {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            format!("Unknown builtin '{name}'"),
        )));
    }
    Ok(())
}

async fn builtin_manifest_simple(
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Json<Manifest>, ServerError> {
    check_internal_secret(&headers)?;
    ensure_builtin_exists(&name)?;
    Ok(Json(build_builtin_manifest(
        &name,
        &BuiltinAddonConfig::default(),
    )))
}

async fn builtin_manifest_configured(
    headers: HeaderMap,
    Path((name, encoded_config)): Path<(String, String)>,
) -> Result<Json<Manifest>, ServerError> {
    check_internal_secret(&headers)?;
    ensure_builtin_exists(&name)?;
    let cfg = decode_builtin_config(&encoded_config);
    Ok(Json(build_builtin_manifest(&name, &cfg)))
}

async fn builtin_stream_simple(
    state: State<AppState>,
    headers: HeaderMap,
    Path((name, media_type, id_json)): Path<(String, String, String)>,
) -> Result<Json<StreamResponse>, ServerError> {
    builtin_stream_inner(
        state,
        headers,
        name,
        BuiltinAddonConfig::default(),
        media_type,
        id_json,
    )
    .await
}

async fn builtin_stream_configured(
    state: State<AppState>,
    headers: HeaderMap,
    Path((name, encoded_config, media_type, id_json)): Path<(String, String, String, String)>,
) -> Result<Json<StreamResponse>, ServerError> {
    let cfg = decode_builtin_config(&encoded_config);
    builtin_stream_inner(state, headers, name, cfg, media_type, id_json).await
}

async fn builtin_stream_inner(
    State(state): State<AppState>,
    headers: HeaderMap,
    name: String,
    cfg: BuiltinAddonConfig,
    media_type: String,
    id_json: String,
) -> Result<Json<StreamResponse>, ServerError> {
    check_internal_secret(&headers)?;
    ensure_builtin_exists(&name)?;
    let raw_id = id_json.strip_suffix(".json").unwrap_or(&id_json);
    let streams = fetch_builtin_streams(&state.http, &name, &cfg, &media_type, raw_id).await?;
    Ok(Json(StreamResponse { streams }))
}
