use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, head, post};
use axum::{Json, Router};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;

use aiostreams_core::constants::{service_metadata, AIOSTREAMS_VERSION, SERVICES};
use aiostreams_core::formatter::{Formatter, FormatterContext};
use aiostreams_core::presets::PresetManager;
use aiostreams_core::proxy::BuiltinProxy;
use aiostreams_core::{
    Addon, ApiError, ErrorCode, ParsedFile, ParsedStream, PresetRef, StreamServiceInfo,
    TorrentInfo, UserData, GLOBAL_CONFIG,
};

use crate::state::{ApiResponse, AppState, ServerError};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/health", get(health))
        .route("/status", get(status))
        .route("/user", head(head_user).get(get_user).post(create_user).put(update_user).delete(delete_user))
        .route("/user/alias", post(create_alias))
        .route("/format", post(format_preview))
        .route("/proxy/{token}/{filename}", get(builtin_proxy))
        .route("/proxy/{token}", get(builtin_proxy_no_filename))
        .route("/catalogs", get(list_catalogs_stub))
        .route("/templates", get(list_templates_stub))
        .route("/debrid/check", post(debrid_check_stub))
        .fallback(any(api_not_found))
}

async fn api_not_found() -> impl IntoResponse {
    (
        StatusCode::NOT_FOUND,
        ApiResponse::<Value>::ok_detail("Not Found", None),
    )
}

async fn health(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    state.db.ping().await?;
    Ok(ApiResponse::<Value>::ok_detail("OK", None))
}

async fn status(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let users = state.db.user_count().await.ok();
    let services: HashMap<&str, Value> = SERVICES
        .iter()
        .filter_map(|id| {
            service_metadata(id).map(|m| {
                (
                    *id,
                    json!({
                        "id": m.id,
                        "name": m.name,
                        "shortName": m.short_name,
                        "capabilities": m.capabilities,
                        "knownNames": m.known_names,
                        "signUpText": m.sign_up_text,
                    }),
                )
            })
        })
        .collect();

    let payload = json!({
        "version": AIOSTREAMS_VERSION,
        "tag": format!("v{AIOSTREAMS_VERSION}"),
        "channel": "stable",
        "commit": "rust-reimpl",
        "buildTime": state.started_at.to_rfc3339(),
        "commitTime": state.started_at.to_rfc3339(),
        "users": users,
        "settings": {
            "baseUrl": GLOBAL_CONFIG.base_url,
            "addonName": GLOBAL_CONFIG.addon_name,
            "alternateDesign": GLOBAL_CONFIG.alternate_design,
            "protected": !GLOBAL_CONFIG.auth_users.is_empty(),
            "searchApiDisabled": !GLOBAL_CONFIG.enable_search_api,
            "presets": PresetManager::list_all(),
            "services": services,
            "limits": {
                "maxAddons": GLOBAL_CONFIG.max_addons,
                "maxStreamExpressions": GLOBAL_CONFIG.max_stream_expressions,
            }
        }
    });

    Ok(ApiResponse::ok(payload))
}

#[derive(Debug, Deserialize)]
struct UuidQuery {
    uuid: Option<String>,
}

async fn head_user(
    State(state): State<AppState>,
    Query(q): Query<UuidQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let uuid = q
        .uuid
        .filter(|u| !u.is_empty())
        .ok_or_else(|| ApiError::with_message(ErrorCode::MissingRequiredFields, "uuid is required"))?;
    if state.db.check_user_exists(&uuid).await? {
        Ok(ApiResponse::ok_detail("User exists", Some(json!({ "uuid": uuid }))))
    } else {
        Err(ServerError(ApiError::new(ErrorCode::UserInvalidDetails)))
    }
}

fn extract_basic_auth(headers: &HeaderMap) -> Option<(String, String)> {
    let raw = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let b64 = raw.strip_prefix("Basic ")?;
    let decoded = STANDARD.decode(b64.trim()).ok()?;
    let text = String::from_utf8(decoded).ok()?;
    let (u, p) = text.split_once(':')?;
    Some((u.to_string(), p.to_string()))
}

async fn get_user(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, password) = extract_basic_auth(&headers).ok_or_else(|| {
        ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "Authorization header (Basic) is required",
        )
    })?;
    let user_data = state.db.get_user(&uuid, &password).await?;
    Ok(ApiResponse::ok(user_data))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UserMutationRequest {
    config: UserData,
    password: String,
    uuid: Option<String>,
}

async fn create_user(
    State(state): State<AppState>,
    Json(req): Json<UserMutationRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let created = state.db.create_user(req.config, &req.password).await?;
    Ok((StatusCode::CREATED, ApiResponse::ok(created)))
}

async fn update_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<UserMutationRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, password) = match extract_basic_auth(&headers) {
        Some(creds) => creds,
        None => {
            let u = req.uuid.clone().ok_or_else(|| {
                ApiError::with_message(ErrorCode::MissingRequiredFields, "uuid is required")
            })?;
            (u, req.password.clone())
        }
    };
    let updated = state.db.update_user(&uuid, &password, req.config).await?;
    Ok(ApiResponse::ok(updated))
}

async fn delete_user(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, password) = extract_basic_auth(&headers).ok_or_else(|| {
        ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "Authorization header (Basic) is required",
        )
    })?;
    state.db.delete_user(&uuid, &password).await?;
    Ok(ApiResponse::<Value>::ok_detail("User deleted", None))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateAliasRequest {
    alias: String,
    uuid: String,
    encrypted_password: String,
}

async fn create_alias(
    State(state): State<AppState>,
    Json(req): Json<CreateAliasRequest>,
) -> Result<impl IntoResponse, ServerError> {
    if req.alias.len() < 3 || req.alias.len() > 64 {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "Alias must be between 3 and 64 characters",
        )));
    }
    state
        .db
        .set_alias(&req.alias, &req.uuid, &req.encrypted_password)
        .await?;
    Ok(ApiResponse::ok_detail(
        "Alias created",
        Some(json!({ "alias": req.alias })),
    ))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FormatPreviewRequest {
    user_data: UserData,
    stream: Option<ParsedStream>,
    #[serde(rename = "type")]
    media_type: Option<String>,
    title: Option<String>,
    year: Option<i32>,
}

async fn format_preview(
    Json(req): Json<FormatPreviewRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let addon_name = req
        .user_data
        .addon_name
        .clone()
        .unwrap_or_else(|| GLOBAL_CONFIG.addon_name.clone());

    let ctx = FormatterContext {
        user_data: req.user_data,
        addon_name,
        media_type: req.media_type.unwrap_or_else(|| "movie".to_string()),
        is_anime: false,
        query_type: "movie".to_string(),
        season: None,
        episode: None,
        metadata: Some(aiostreams_core::ExtendedMetadata {
            title: Some(req.title.unwrap_or_else(|| "Sample Movie".to_string())),
            year: Some(req.year.unwrap_or(2024)),
            runtime: Some(120),
            ..Default::default()
        }),
        max_se_score: 0.0,
        max_regex_score: 0.0,
    };

    let sample_stream = req.stream.unwrap_or_else(|| ParsedStream {
        id: "sample-1".to_string(),
        proxied: Some(false),
        addon: Addon {
            instance_id: Some("sample".to_string()),
            preset: PresetRef {
                id: "torrentio".to_string(),
                preset_type: "torrentio".to_string(),
                options: HashMap::new(),
            },
            manifest_url: "https://torrentio.strem.fun/manifest.json".to_string(),
            enabled: true,
            resources: None,
            media_types: None,
            name: "Torrentio".to_string(),
            identifier: None,
            display_identifier: None,
            timeout: 10_000,
            library: None,
            format_passthrough: None,
            result_passthrough: None,
            pin_position: None,
            service_wrapped: None,
            headers: None,
            ip: None,
        },
        parsed_file: Some(ParsedFile {
            resolution: Some("2160p".to_string()),
            quality: Some("BluRay REMUX".to_string()),
            encode: Some("HEVC".to_string()),
            visual_tags: vec!["DV".to_string(), "HDR10".to_string()],
            audio_tags: vec!["TrueHD".to_string(), "Atmos".to_string()],
            audio_channels: vec!["7.1".to_string()],
            languages: vec!["English".to_string()],
            release_group: Some("FraMeSToR".to_string()),
            title: Some("Sample Movie".to_string()),
            year: Some("2024".to_string()),
            ..Default::default()
        }),
        message: None,
        regex_matched: None,
        ranked_regexes_matched: None,
        regex_score: None,
        keyword_matched: None,
        stream_expression_matched: None,
        ranked_stream_expressions_matched: None,
        stream_expression_score: None,
        size: Some(45_000_000_000),
        folder_size: None,
        stream_type: "debrid".to_string(),
        indexer: Some("1337x".to_string()),
        age: Some(48.0),
        torrent: Some(TorrentInfo {
            seeders: Some(120),
            ..Default::default()
        }),
        country_whitelist: None,
        not_web_ready: None,
        binge_group: None,
        request_headers: None,
        response_headers: None,
        video_hash: None,
        subtitles: None,
        filename: Some("Sample.Movie.2024.2160p.UHD.BluRay.REMUX.DV.HDR10.TrueHD.Atmos.7.1.HEVC-FraMeSToR.mkv".to_string()),
        folder_name: None,
        service: Some(StreamServiceInfo {
            id: "realdebrid".to_string(),
            cached: true,
        }),
        duration: Some(7_200_000),
        bitrate: Some(50_000_000),
        library: Some(false),
        id_matched: Some(true),
        seadex: None,
        passthrough: None,
        url: Some("https://example.com/stream.mkv".to_string()),
        nzb_url: None,
        info_url: None,
        release_key: None,
        failover_variants: None,
        servers: None,
        rar_urls: None,
        zip_urls: None,
        seven_zip_urls: None,
        tgz_urls: None,
        tar_urls: None,
        yt_id: None,
        external_url: None,
        preloading: None,
        error: None,
        original_name: None,
        original_description: None,
        extra: None,
        other_behavior_hints: None,
    });

    let formatter = Formatter::from_context(ctx);
    let formatted = formatter.format(&sample_stream);
    Ok(ApiResponse::ok(json!({
        "name": formatted.name,
        "description": formatted.description,
    })))
}

async fn builtin_proxy_no_filename(
    state: State<AppState>,
    Path(token): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    builtin_proxy(state, Path((token, String::new())), headers).await
}

async fn builtin_proxy(
    State(state): State<AppState>,
    Path((token, _filename)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    let (_auth, payload) = BuiltinProxy::decode_token(&token)?;

    let mut req = state.http.get(&payload.url);
    if let Some(range) = headers.get(header::RANGE) {
        req = req.header(header::RANGE, range);
    }
    if let Some(ref custom_headers) = payload.request_headers {
        for (k, v) in custom_headers {
            req = req.header(k.as_str(), v.as_str());
        }
    }

    let upstream = req
        .send()
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;

    let status =
        StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut builder = Response::builder().status(status);
    for h_name in [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::ACCEPT_RANGES,
        header::CONTENT_DISPOSITION,
    ] {
        if let Some(val) = upstream.headers().get(&h_name) {
            builder = builder.header(&h_name, val);
        }
    }
    if let Some(ref resp_headers) = payload.response_headers {
        for (k, v) in resp_headers {
            builder = builder.header(k.as_str(), v.as_str());
        }
    }

    let body = Body::from_stream(upstream.bytes_stream());
    builder
        .body(body)
        .map_err(|e| ServerError(ApiError::with_message(ErrorCode::InternalServerError, e.to_string())))
}

async fn list_catalogs_stub() -> impl IntoResponse {
    ApiResponse::ok(json!([]))
}

async fn list_templates_stub() -> impl IntoResponse {
    ApiResponse::ok(json!([]))
}

async fn debrid_check_stub() -> impl IntoResponse {
    ApiResponse::ok(json!({ "checked": [] }))
}
