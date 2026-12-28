use axum::extract::{Path, State};
use axum::routing::get;
use axum::{Json, Router};

use aiostreams_core::assert_config_access_key;
use aiostreams_core::constants::AIOSTREAMS_VERSION;
use aiostreams_core::transformers::{
    transform_chill_link_streams, ChillLinkManifest, ChillLinkStreamsResponse,
};
use aiostreams_core::{AioStreams, AioStreamsOptions, ApiError, ErrorCode, GLOBAL_CONFIG};

use crate::state::{AppState, ServerError};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/{uuid}/{encrypted_password}/manifest", get(manifest))
        .route("/{uuid}/{encrypted_password}/streams/{media_type}/{id_json}", get(streams))
        .route("/u/{alias}/manifest", get(alias_manifest))
        .route("/u/{alias}/streams/{media_type}/{id_json}", get(alias_streams))
}

async fn manifest(
    State(state): State<AppState>,
    Path((uuid, encrypted_password)): Path<(String, String)>,
) -> Result<Json<ChillLinkManifest>, ServerError> {
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    Ok(Json(ChillLinkManifest {
        id: format!("{}.{}", GLOBAL_CONFIG.addon_id, user_data.scope_id_suffix()),
        name: user_data
            .addon_name
            .unwrap_or_else(|| GLOBAL_CONFIG.addon_name.clone()),
        version: AIOSTREAMS_VERSION.to_string(),
        description: user_data
            .addon_description
            .unwrap_or_else(|| GLOBAL_CONFIG.addon_description.clone()),
        supported_endpoints: vec!["streams"],
    }))
}

async fn streams(
    State(state): State<AppState>,
    Path((uuid, encrypted_password, media_type, id_json)): Path<(String, String, String, String)>,
) -> Result<Json<ChillLinkStreamsResponse>, ServerError> {
    let id = id_json.trim_end_matches(".json");
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    let mut engine = AioStreams::new(user_data, AioStreamsOptions::default());
    engine.initialise().await?;
    let resp = engine.get_streams(id, &media_type).await?;
    Ok(Json(transform_chill_link_streams(&resp.data.streams)))
}

async fn resolve_alias_pair(
    state: &AppState,
    alias: &str,
) -> Result<(String, String), ServerError> {
    state
        .db
        .resolve_alias(alias)
        .await?
        .ok_or_else(|| ServerError(ApiError::new(ErrorCode::UserInvalidDetails)))
}

async fn alias_manifest(
    state: State<AppState>,
    Path(alias): Path<String>,
) -> Result<Json<ChillLinkManifest>, ServerError> {
    let (uuid, enc_pw) = resolve_alias_pair(&state, &alias).await?;
    manifest(state, Path((uuid, enc_pw))).await
}

async fn alias_streams(
    state: State<AppState>,
    Path((alias, media_type, id_json)): Path<(String, String, String)>,
) -> Result<Json<ChillLinkStreamsResponse>, ServerError> {
    let (uuid, enc_pw) = resolve_alias_pair(&state, &alias).await?;
    streams(state, Path((uuid, enc_pw, media_type, id_json))).await
}
