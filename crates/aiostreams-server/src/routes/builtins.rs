use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router};

use aiostreams_core::builtins::{
    build_builtin_manifest, decode_builtin_config, fetch_builtin_streams, gdrive_access_token,
    gdrive_list_files, normalize_builtin_slug, BuiltinAddonConfig,
};
use aiostreams_core::constants::INTERNAL_SECRET_HEADER;
use aiostreams_core::crypto::from_url_safe_base64;
use aiostreams_core::presets::PresetManager;
use aiostreams_core::{ApiError, ErrorCode, Manifest, StreamResponse, GLOBAL_CONFIG};

use crate::state::{AppState, ServerError};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/gdrive/manifest.json", get(gdrive_manifest_simple))
        .route("/gdrive/{encoded_config}/manifest.json", get(gdrive_manifest_cfg))
        .route(
            "/gdrive/{encoded_config}/catalog/{media_type}/{id_or_extras}",
            get(gdrive_catalog),
        )
        .route(
            "/gdrive/{encoded_config}/meta/{media_type}/{id_json}",
            get(gdrive_meta),
        )
        .route(
            "/gdrive/{encoded_config}/stream/{media_type}/{id_json}",
            get(gdrive_stream),
        )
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

fn decode_gdrive_json(encoded: &str) -> serde_json::Value {
    from_url_safe_base64(encoded)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_else(|| serde_json::json!({}))
}

async fn gdrive_manifest_simple() -> Json<Manifest> {
    Json(build_builtin_manifest("gdrive", &BuiltinAddonConfig::default()))
}

async fn gdrive_manifest_cfg() -> Json<Manifest> {
    Json(build_builtin_manifest("gdrive", &BuiltinAddonConfig::default()))
}

async fn gdrive_catalog(
    State(state): State<AppState>,
    Path((encoded_config, _media_type, _id_or_extras)): Path<(String, String, String)>,
) -> Json<serde_json::Value> {
    let cfg = decode_gdrive_json(&encoded_config);
    let files = gdrive_list_files(&state.http, &cfg, None).await;
    let metas: Vec<serde_json::Value> = files
        .into_iter()
        .filter_map(|f| {
            let fid = f.get("id")?.as_str()?;
            let name = f.get("name")?.as_str()?;
            Some(serde_json::json!({
                "id": format!("gdrive:{fid}"),
                "type": "movie",
                "name": name,
            }))
        })
        .collect();
    Json(serde_json::json!({ "metas": metas }))
}

async fn gdrive_meta(
    Path((_encoded_config, media_type, id_json)): Path<(String, String, String)>,
) -> Json<serde_json::Value> {
    let id = id_json.strip_suffix(".json").unwrap_or(&id_json);
    Json(serde_json::json!({
        "meta": { "id": id, "type": media_type, "name": id }
    }))
}

async fn gdrive_stream(
    State(state): State<AppState>,
    Path((encoded_config, _media_type, id_json)): Path<(String, String, String)>,
) -> Json<serde_json::Value> {
    let cfg = decode_gdrive_json(&encoded_config);
    let raw_id = id_json.strip_suffix(".json").unwrap_or(&id_json);
    let token = gdrive_access_token(&state.http, &cfg).await;
    if let Some(fid) = raw_id.strip_prefix("gdrive:") {
        let mut hints = serde_json::json!({});
        if let Some(tok) = token {
            hints = serde_json::json!({
                "notWebReady": true,
                "proxyHeaders": {
                    "request": { "Authorization": format!("Bearer {tok}") }
                }
            });
        }
        return Json(serde_json::json!({
            "streams": [{
                "name": "Google Drive",
                "url": format!("https://www.googleapis.com/drive/v3/files/{fid}?alt=media"),
                "behaviorHints": hints,
            }]
        }));
    }
    Json(serde_json::json!({ "streams": [] }))
}
