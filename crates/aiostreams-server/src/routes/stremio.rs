use axum::extract::{OriginalUri, Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};

use aiostreams_core::assert_config_access_key;
use aiostreams_core::constants::AIOSTREAMS_VERSION;
use aiostreams_core::{
    AioStreams, AioStreamsOptions, ApiError, CatalogResponse, ErrorCode, Manifest,
    ManifestBehaviorHints, MetaResponse, StremioTransformer, SubtitleResponse,
    TransformStreamOptions, UserData, GLOBAL_CONFIG,
};

use crate::auth_middleware::require_session_if_auth_required;
use crate::state::{AppState, ServerError};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/manifest.json", get(public_manifest))
        .route("/configure", get(configure_page))
        .route("/configure/", get(configure_page))
        .route("/stream/{media_type}/{id_json}", get(public_stream))
        .route("/{uuid}/{encrypted_password}/manifest.json", get(auth_manifest))
        .route("/{uuid}/{encrypted_password}/configure", get(configure_page))
        .route("/{uuid}/{encrypted_password}/configure/", get(configure_page))
        .route("/{uuid}/{encrypted_password}/stream/{media_type}/{id_json}", get(auth_stream))
        .route("/{uuid}/{encrypted_password}/catalog/{media_type}/{id_or_extras}", get(auth_catalog_simple))
        .route("/{uuid}/{encrypted_password}/catalog/{media_type}/{id}/{extras_json}", get(auth_catalog_extras))
        .route("/{uuid}/{encrypted_password}/meta/{media_type}/{id_json}", get(auth_meta))
        .route("/{uuid}/{encrypted_password}/subtitles/{media_type}/{id_or_extras}", get(auth_subtitles_simple))
        .route("/{uuid}/{encrypted_password}/subtitles/{media_type}/{id}/{extras_json}", get(auth_subtitles_extras))
        .route("/{uuid}/{encrypted_password}/addon_catalog/{media_type}/{id_json}", get(auth_addon_catalog))
        .route("/u/{alias}/manifest.json", get(alias_manifest))
        .route("/u/{alias}/configure", get(configure_page))
        .route("/u/{alias}/configure/", get(configure_page))
        .route("/u/{alias}/stream/{media_type}/{id_json}", get(alias_stream))
        .route("/u/{alias}/catalog/{media_type}/{id_or_extras}", get(alias_catalog_simple))
        .route("/u/{alias}/catalog/{media_type}/{id}/{extras_json}", get(alias_catalog_extras))
        .route("/u/{alias}/meta/{media_type}/{id_json}", get(alias_meta))
        .route("/u/{alias}/subtitles/{media_type}/{id_or_extras}", get(alias_subtitles_simple))
        .route("/u/{alias}/subtitles/{media_type}/{id}/{extras_json}", get(alias_subtitles_extras))
        .route("/u/{alias}/addon_catalog/{media_type}/{id_json}", get(alias_addon_catalog))
}

pub async fn serve_spa_or_fallback(frontend_dir: Option<&std::path::Path>) -> Response {
    if let Some(dir) = frontend_dir {
        let index_path = dir.join("index.html");
        if let Ok(html) = tokio::fs::read_to_string(&index_path).await {
            return (
                StatusCode::OK,
                [(header::CACHE_CONTROL, "no-cache")],
                Html(html),
            )
                .into_response();
        }
    }
    Html(format!(
        r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>{name} — Configuration</title>
  <style>
    body {{ font-family: system-ui, sans-serif; max-width: 780px; margin: 3rem auto; padding: 0 1.25rem; background: #0d1117; color: #e6edf3; }}
    code {{ background: #161b22; padding: 0.2rem 0.45rem; border-radius: 6px; }}
    .card {{ background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 1.25rem; margin-top: 1.25rem; }}
    a {{ color: #58a6ff; }}
  </style>
</head>
<body>
  <h1>{name} <small>v{ver}</small></h1>
  <p>{desc}</p>
  <div class="card">
    <h2>REST &amp; Stremio Endpoints</h2>
    <ul>
      <li><code>GET /api/v1/health</code> — Database &amp; service health</li>
      <li><code>GET /api/v1/status</code> — Instance capabilities, presets, and services</li>
      <li><code>POST /api/v1/user</code> — Create encrypted configuration (<code>uuid</code> + <code>encryptedPassword</code>)</li>
      <li><code>POST /api/v1/format</code> — Preview stream formatting templates</li>
      <li><code>GET /stremio/{{uuid}}/{{encryptedPassword}}/manifest.json</code> — Stremio manifest</li>
      <li><code>GET /stremio/{{uuid}}/{{encryptedPassword}}/stream/{{type}}/{{id}}.json</code> — Aggregated streams</li>
    </ul>
  </div>
</body>
</html>"#,
        name = GLOBAL_CONFIG.addon_name,
        ver = AIOSTREAMS_VERSION,
        desc = GLOBAL_CONFIG.addon_description,
    ))
    .into_response()
}

async fn configure_page(
    State(state): State<AppState>,
    uri: OriginalUri,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = require_session_if_auth_required(&headers, uri.path()) {
        return resp;
    }
    serve_spa_or_fallback(state.frontend_dir.as_deref()).await
}

async fn public_manifest() -> Json<Manifest> {
    Json(build_manifest(None, &AioStreams::new(UserData::default(), AioStreamsOptions::default())))
}

async fn public_stream() -> Json<aiostreams_core::AioStreamResponse> {
    Json(StremioTransformer::create_dynamic_error(
        "stream",
        "Please configure the addon first",
    ))
}

async fn auth_manifest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((uuid, encrypted_password)): Path<(String, String)>,
) -> Result<Json<Manifest>, ServerError> {
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    record_stremio_analytics(&state, &headers, Some(&uuid), "manifest", &user_data, Vec::new());
    let mut engine = AioStreams::new(
        user_data.clone(),
        AioStreamsOptions {
            skip_failed_addons: true,
            bypass_manifest_cache: false,
        },
    );
    engine.initialise().await?;
    Ok(Json(build_manifest(Some(&user_data), &engine)))
}

async fn alias_manifest(
    state: State<AppState>,
    headers: HeaderMap,
    Path(alias): Path<String>,
) -> Result<Json<Manifest>, ServerError> {
    let (uuid, enc_pw) = state
        .db
        .resolve_alias(&alias)
        .await?
        .ok_or_else(|| ApiError::new(ErrorCode::UserInvalidDetails))?;
    auth_manifest(state, headers, Path((uuid, enc_pw))).await
}

fn record_stremio_analytics(
    state: &AppState,
    headers: &HeaderMap,
    uuid: Option<&str>,
    resource: &str,
    user_data: &UserData,
    addon_samples: Vec<aiostreams_core::dashboard_store::AddonAnalyticsSample>,
) {
    let ip = headers
        .get("x-forwarded-for")
        .or_else(|| headers.get("x-real-ip"))
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(',').next().unwrap_or(s).trim().to_string())
        .unwrap_or_else(|| "0.0.0.0".to_string());
    let ua = headers
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let addons: Vec<String> = user_data
        .presets
        .as_ref()
        .map(|p| p.iter().map(|x| x.preset_type.clone()).collect())
        .unwrap_or_default();
    let services: Vec<String> = user_data
        .services
        .as_ref()
        .map(|s| {
            s.iter()
                .filter(|x| x.enabled.unwrap_or(true))
                .map(|x| x.id.clone())
                .collect()
        })
        .unwrap_or_default();
    let formatter = if user_data.formatter.id.is_empty() {
        "gdrive".to_string()
    } else {
        user_data.formatter.id.clone()
    };
    let db = state.db.clone();
    let uid = uuid.map(str::to_string);
    let res_s = resource.to_string();
    tokio::spawn(async move {
        db.record_request_analytics(
            uid.as_deref(),
            &res_s,
            &ip,
            ua.as_deref(),
            addons,
            services,
            formatter,
            addon_samples,
            None,
        )
        .await;
    });
}

fn build_manifest(user_data: Option<&UserData>, engine: &AioStreams) -> Manifest {
    let mut addon_id = GLOBAL_CONFIG.addon_id.clone();
    if let Some(ud) = user_data {
        addon_id.push('.');
        addon_id.push_str(&ud.scope_id_suffix());
    }

    let mut types = Vec::new();
    for res in &engine.final_resources {
        let r_types: &[String] = match res {
            aiostreams_core::ManifestResource::Simple(_) => &[],
            aiostreams_core::ManifestResource::Detailed(d) => &d.types,
        };
        for t in r_types {
            if !types.contains(t) {
                types.push(t.clone());
            }
        }
    }

    let epg = engine.is_epg_provider();
    let catchup = engine.catchup_days();

    Manifest {
        id: addon_id,
        name: user_data
            .and_then(|u| u.addon_name.clone())
            .unwrap_or_else(|| GLOBAL_CONFIG.addon_name.clone()),
        description: Some(
            user_data
                .and_then(|u| u.addon_description.clone())
                .unwrap_or_else(|| GLOBAL_CONFIG.addon_description.clone()),
        ),
        version: AIOSTREAMS_VERSION.to_string(),
        types,
        id_prefixes: None,
        resources: engine.final_resources.clone(),
        catalogs: engine.final_catalogs.clone(),
        addon_catalogs: if engine.final_addon_catalogs.is_empty() {
            None
        } else {
            Some(engine.final_addon_catalogs.clone())
        },
        background: user_data.and_then(|u| u.addon_background.clone()),
        logo: user_data
            .and_then(|u| u.addon_logo.clone())
            .or_else(|| {
                Some(format!(
                    "https://raw.githubusercontent.com/Viren070/AIOStreams/refs/heads/main/packages/frontend/public/logo{}.png",
                    if GLOBAL_CONFIG.alternate_design { "_alt" } else { "" }
                ))
            }),
        contact_email: None,
        behavior_hints: Some(ManifestBehaviorHints {
            configurable: Some(true),
            configuration_required: Some(user_data.is_none()),
            epg_provider: if epg { Some(true) } else { None },
            catchup_days: if catchup > 0 { Some(catchup) } else { None },
            ..Default::default()
        }),
    }
}

async fn auth_stream(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((uuid, encrypted_password, media_type, id_json)): Path<(String, String, String, String)>,
) -> Result<Json<aiostreams_core::AioStreamResponse>, ServerError> {
    let id = id_json.trim_end_matches(".json");
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    let transformer = StremioTransformer::new(user_data.clone());

    let provide_stream_data = match GLOBAL_CONFIG.provide_stream_data {
        Some(v) => v,
        None => headers
            .get(axum::http::header::USER_AGENT)
            .and_then(|v| v.to_str().ok())
            .map(|ua| ua.starts_with("AIO"))
            .unwrap_or(false),
    };

    let mut engine = AioStreams::new(user_data.clone(), AioStreamsOptions::default());
    if let Err(e) = engine.initialise().await {
        return Ok(Json(StremioTransformer::create_dynamic_error(
            "stream",
            &e.message,
        )));
    }
    let disable_autoplay = engine.should_stop_auto_play(&media_type, id);
    let response = engine.get_streams(id, &media_type).await?;
    let addon_samples: Vec<aiostreams_core::dashboard_store::AddonAnalyticsSample> = response
        .data
        .statistics
        .iter()
        .map(|s| aiostreams_core::dashboard_store::AddonAnalyticsSample {
            preset_type: s.title.clone(),
            instance_hash: s.title.clone(),
            addon_name: Some(s.title.clone()),
            status: "ok".to_string(),
            latency_ms: 0,
            raw_count: 1,
            final_count: 1,
            error_kind: None,
        })
        .collect();
    record_stremio_analytics(&state, &headers, Some(&uuid), "stream", &user_data, addon_samples);
    let fmt_ctx = engine.formatter_context();
    Ok(Json(transformer.transform_streams(
        &response,
        fmt_ctx,
        TransformStreamOptions {
            provide_stream_data,
            disable_autoplay,
        },
    )))
}

async fn alias_stream(
    state: State<AppState>,
    headers: HeaderMap,
    Path((alias, media_type, id_json)): Path<(String, String, String)>,
) -> Result<Json<aiostreams_core::AioStreamResponse>, ServerError> {
    let (uuid, enc_pw) = state
        .db
        .resolve_alias(&alias)
        .await?
        .ok_or_else(|| ApiError::new(ErrorCode::UserInvalidDetails))?;
    auth_stream(
        state,
        headers,
        Path((uuid, enc_pw, media_type, id_json)),
    )
    .await
}

async fn auth_catalog_simple(
    State(state): State<AppState>,
    Path((uuid, encrypted_password, media_type, id_or_extras)): Path<(String, String, String, String)>,
) -> Result<Json<CatalogResponse>, ServerError> {
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    let mut engine = AioStreams::new(user_data, AioStreamsOptions::default());
    engine.initialise().await?;
    let id = id_or_extras.trim_end_matches(".json");
    let metas = engine.get_catalog(&media_type, id, None).await?;
    Ok(Json(CatalogResponse { metas }))
}

async fn auth_catalog_extras(
    State(state): State<AppState>,
    Path((uuid, encrypted_password, media_type, id, extras_json)): Path<(
        String,
        String,
        String,
        String,
        String,
    )>,
) -> Result<Json<CatalogResponse>, ServerError> {
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    let mut engine = AioStreams::new(user_data, AioStreamsOptions::default());
    engine.initialise().await?;
    let extras = extras_json.trim_end_matches(".json");
    let metas = engine.get_catalog(&media_type, &id, Some(extras)).await?;
    Ok(Json(CatalogResponse { metas }))
}

async fn auth_meta(
    State(state): State<AppState>,
    Path((uuid, encrypted_password, media_type, id_json)): Path<(String, String, String, String)>,
) -> Result<Json<MetaResponse>, ServerError> {
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    let mut engine = AioStreams::new(user_data, AioStreamsOptions::default());
    engine.initialise().await?;
    let id = id_json.trim_end_matches(".json");
    let meta = engine.get_meta(&media_type, id).await?;
    Ok(Json(MetaResponse { meta }))
}

async fn auth_subtitles_simple(
    State(state): State<AppState>,
    Path((uuid, encrypted_password, media_type, id_or_extras)): Path<(String, String, String, String)>,
) -> Result<Json<SubtitleResponse>, ServerError> {
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    let mut engine = AioStreams::new(user_data, AioStreamsOptions::default());
    engine.initialise().await?;
    let id = id_or_extras.trim_end_matches(".json");
    let subtitles = engine.get_subtitles(&media_type, id, None).await?;
    Ok(Json(SubtitleResponse { subtitles }))
}

async fn auth_subtitles_extras(
    State(state): State<AppState>,
    Path((uuid, encrypted_password, media_type, id, extras_json)): Path<(
        String,
        String,
        String,
        String,
        String,
    )>,
) -> Result<Json<SubtitleResponse>, ServerError> {
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    let mut engine = AioStreams::new(user_data, AioStreamsOptions::default());
    engine.initialise().await?;
    let extras = extras_json.trim_end_matches(".json");
    let subtitles = engine.get_subtitles(&media_type, &id, Some(extras)).await?;
    Ok(Json(SubtitleResponse { subtitles }))
}

async fn alias_addon_catalog(
    state: State<AppState>,
    Path((alias, media_type, id_json)): Path<(String, String, String)>,
) -> Result<Json<aiostreams_core::AddonCatalogResponse>, ServerError> {
    let (uuid, enc_pw) = resolve_alias_pair(&state, &alias).await?;
    auth_addon_catalog(state, Path((uuid, enc_pw, media_type, id_json))).await
}

async fn alias_catalog_simple(
    state: State<AppState>,
    Path((alias, media_type, id_or_extras)): Path<(String, String, String)>,
) -> Result<Json<CatalogResponse>, ServerError> {
    let (uuid, enc_pw) = resolve_alias_pair(&state, &alias).await?;
    auth_catalog_simple(state, Path((uuid, enc_pw, media_type, id_or_extras))).await
}

async fn alias_catalog_extras(
    state: State<AppState>,
    Path((alias, media_type, id, extras_json)): Path<(String, String, String, String)>,
) -> Result<Json<CatalogResponse>, ServerError> {
    let (uuid, enc_pw) = resolve_alias_pair(&state, &alias).await?;
    auth_catalog_extras(state, Path((uuid, enc_pw, media_type, id, extras_json))).await
}

async fn alias_meta(
    state: State<AppState>,
    Path((alias, media_type, id_json)): Path<(String, String, String)>,
) -> Result<Json<MetaResponse>, ServerError> {
    let (uuid, enc_pw) = resolve_alias_pair(&state, &alias).await?;
    auth_meta(state, Path((uuid, enc_pw, media_type, id_json))).await
}

async fn alias_subtitles_simple(
    state: State<AppState>,
    Path((alias, media_type, id_or_extras)): Path<(String, String, String)>,
) -> Result<Json<SubtitleResponse>, ServerError> {
    let (uuid, enc_pw) = resolve_alias_pair(&state, &alias).await?;
    auth_subtitles_simple(state, Path((uuid, enc_pw, media_type, id_or_extras))).await
}

async fn alias_subtitles_extras(
    state: State<AppState>,
    Path((alias, media_type, id, extras_json)): Path<(String, String, String, String)>,
) -> Result<Json<SubtitleResponse>, ServerError> {
    let (uuid, enc_pw) = resolve_alias_pair(&state, &alias).await?;
    auth_subtitles_extras(state, Path((uuid, enc_pw, media_type, id, extras_json))).await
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

async fn auth_addon_catalog(
    State(state): State<AppState>,
    Path((uuid, encrypted_password, media_type, id_json)): Path<(String, String, String, String)>,
) -> Result<Json<aiostreams_core::AddonCatalogResponse>, ServerError> {
    let user_data = state.load_effective_user(&uuid, &encrypted_password).await?;
    assert_config_access_key(&user_data)?;
    let mut engine = AioStreams::new(user_data, AioStreamsOptions::default());
    engine.initialise().await?;
    let id = id_json.trim_end_matches(".json");
    let addons = engine.get_addon_catalog(&media_type, id).await?;
    Ok(Json(aiostreams_core::AddonCatalogResponse { addons }))
}
