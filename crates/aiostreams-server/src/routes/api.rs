use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{any, delete, get, head, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;

use aiostreams_core::auth::{
    assert_config_access_key, get_config_access_key, is_oidc_available, Permission,
};
use aiostreams_core::constants::{service_metadata, AIOSTREAMS_VERSION, SERVICES};
use aiostreams_core::crypto::{decrypt_string, encrypt_string, IdType};
use aiostreams_core::debrid::{
    decode_file_info, decode_store_auth, get_debrid_service, ParsedPlaybackUrl,
};
use aiostreams_core::formatter::{Formatter, FormatterContext};
use aiostreams_core::metadata::{anime_entry_to_json_map, MetadataService};
use aiostreams_core::play_chain::run_play_chain;
use aiostreams_core::poster::create_poster_service_from_params;
use aiostreams_core::presets::PresetManager;
use aiostreams_core::proxy::{create_proxy, BuiltinProxy};
use aiostreams_core::sync::{resolve_synced_regex, resolve_synced_sel, SyncResolveResponse};
use aiostreams_core::templates::TemplateManager;
use aiostreams_core::transformers::{
    build_nab_caps_xml, build_nab_search_xml, transform_search_api_streams,
};
use aiostreams_core::{
    Addon, AioStreams, AioStreamsOptions, ApiError, ErrorCode, ParsedFile, ParsedStream,
    PresetRef, StreamProxyConfig, StreamServiceInfo, TorrentInfo, UserData, GLOBAL_CONFIG,
};

use crate::auth_middleware::{
    attach_session, clear_config_session_cookie, inject_access_key, parse_basic_auth, read_cookie,
    require_permission_api, resolve_config_credentials, set_config_session_cookie,
    CONFIG_SESSION_COOKIE,
};
use crate::state::{ApiResponse, AppState, ServerError};

pub fn router() -> Router<AppState> {
    Router::new()
        .nest("/auth", super::auth::router())
        .nest("/dashboard", super::dashboard::router())
        .nest("/profiles", super::extras::profiles_router())
        .nest("/linked-accounts", super::extras::linked_accounts_router())
        .nest("/reports", super::extras::reports_router())
        .nest("/sabnzbd", super::extras::sabnzbd_router())
        .nest("/qbittorrent", super::extras::qbittorrent_router())
        .nest("/jellyfin", super::extras::jellyfin_api_router())
        .nest("/usenet", super::extras::usenet_api_router())
        .nest("/engine", super::extras::engine_api_router())
        .route("/oauth/exchange/gdrive", post(super::extras::gdrive_oauth_exchange))
        .route("/health", get(health))
        .route("/status", get(status))
        .route(
            "/user",
            head(head_user)
                .get(get_user)
                .post(create_user)
                .put(update_user)
                .delete(delete_user),
        )
        .route(
            "/user/session",
            post(create_user_session).delete(delete_user_session),
        )
        .route("/user/sessions", delete(delete_all_user_sessions))
        .route("/user/password", post(change_user_password))
        .route("/user/alias", post(create_alias))
        .route("/user/encrypt", post(encrypt_user_payload))
        .route("/user/decrypt", post(decrypt_user_payload))
        .route("/user/verify", post(super::extras::user_verify))
        .route("/user/analytics", get(super::extras::user_analytics))
        .route("/user/client-agents", get(super::extras::user_client_agents))
        .route("/user/watch-state", get(super::extras::user_watch_state))
        .route("/user/variants/evaluate", post(super::extras::user_variants_evaluate))
        .route("/user/health-checks/test", post(super::extras::user_health_checks_test))
        .route("/format", post(format_preview))
        .route("/proxy/public-ip", get(proxy_public_ip))
        .route("/proxy/generate", post(super::extras::proxy_generate))
        .route("/proxy/{token}/{filename}", get(builtin_proxy))
        .route("/proxy/{token}", get(builtin_proxy_no_filename))
        .route("/search", get(search_api_get).post(search_api_post))
        .route("/catalogs", get(list_catalogs_get).post(list_catalogs_post))
        .route("/templates", get(list_templates))
        .route("/posters/{service}", get(poster_redirect))
        .route("/anime", get(anime_lookup))
        .route("/sync/resolve", post(sync_resolve))
        .route("/debrid/check", post(debrid_check))
        .route(
            "/debrid/playback/{store_auth}/{fallback_key}/{file_info}/{metadata_id}/{filename}",
            get(debrid_playback),
        )
        .route(
            "/debrid/playback/{store_auth}/{fallback_key}/{file_info}/{metadata_id}",
            get(debrid_playback_no_filename),
        )
        .route("/torznab", get(torznab_endpoint))
        .route("/torznab/api", get(torznab_endpoint))
        .route("/newznab", get(newznab_endpoint))
        .route("/newznab/api", get(newznab_endpoint))
        .fallback(any(api_not_found))
}

async fn api_not_found() -> impl IntoResponse {
    ServerError(ApiError::new(ErrorCode::NotFound))
}

async fn health(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    state.db.ping().await?;
    Ok(ApiResponse::<Value>::ok_detail("OK", None))
}

fn default_service_credentials(id: &str) -> Vec<Value> {
    match id {
        "easynews" => vec![
            json!({ "id": "username", "name": "Username", "description": "Easynews username", "type": "string", "required": true }),
            json!({ "id": "password", "name": "Password", "description": "Easynews password", "type": "password", "required": true }),
        ],
        "nzbdav" | "altmount" => vec![
            json!({ "id": "url", "name": "Server URL", "description": "SABnzbd-compatible API URL", "type": "string", "required": true }),
            json!({ "id": "apiKey", "name": "API Key", "description": "API Key", "type": "password", "required": true }),
            json!({ "id": "webdavUrl", "name": "WebDAV URL", "description": "WebDAV base URL for streaming", "type": "string", "required": false }),
        ],
        _ => vec![
            json!({ "id": "apiKey", "name": "API Key", "description": "Service API key or token", "type": "password", "required": true }),
        ],
    }
}

fn preset_default_options(id: &str, builtin: bool) -> Vec<Value> {
    let mut opts = vec![
        json!({ "id": "name", "name": "Name", "description": "Custom display name for this addon", "type": "string", "required": false }),
        json!({ "id": "timeout", "name": "Timeout (ms)", "description": "Override addon request timeout in milliseconds", "type": "number", "required": false }),
    ];
    if matches!(id, "prowlarr" | "torznab" | "newznab") {
        opts.push(json!({ "id": "url", "name": "URL", "description": "Indexer endpoint URL", "type": "string", "required": true }));
        opts.push(json!({ "id": "apiKey", "name": "API Key", "description": "Indexer API key", "type": "password", "required": true }));
    } else if id == "easynews-search" {
        opts.push(json!({ "id": "username", "name": "Username", "description": "Easynews username", "type": "string", "required": false }));
        opts.push(json!({ "id": "password", "name": "Password", "description": "Easynews password", "type": "password", "required": false }));
    } else if !builtin {
        opts.push(json!({ "id": "manifestUrl", "name": "Manifest URL", "description": "Override the addon manifest.json URL", "type": "string", "required": id == "custom" }));
    }
    opts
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
                        "credentials": default_service_credentials(m.id),
                    }),
                )
            })
        })
        .collect();

    let presets: Vec<Value> = PresetManager::list_all()
        .iter()
        .map(|p| {
            json!({
                "ID": p.id,
                "NAME": p.name,
                "DESCRIPTION": p.description,
                "SUPPORTED_RESOURCES": p.supported_resources,
                "SUPPORTED_STREAM_TYPES": p.supported_stream_types,
                "SUPPORTED_SERVICES": p.supported_services,
                "BUILTIN": p.builtin,
                "CATEGORY": p.category,
                "OPTIONS": preset_default_options(p.id, p.builtin),
            })
        })
        .collect();

    let empty_proxy = json!({
        "enabled": Value::Null,
        "id": Value::Null,
        "url": Value::Null,
        "publicUrl": Value::Null,
        "publicIp": Value::Null,
        "credentials": Value::Null,
        "proxiedServices": Value::Null,
        "disableProxiedAddons": false,
    });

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
            "protected": GLOBAL_CONFIG.auth_required,
            "searchApiDisabled": !GLOBAL_CONFIG.enable_search_api,
            "nabApiDisabled": !GLOBAL_CONFIG.enable_nab_api,
            "analyticsEnabled": GLOBAL_CONFIG.analytics_enabled,
            "userAnalyticsEnabled": GLOBAL_CONFIG.user_analytics_enabled,
            "configSessionsEnabled": GLOBAL_CONFIG.config_sessions_enabled,
            "loggingSensitiveInfo": false,
            "community": {
                "url": aiostreams_core::community::community_url(),
                "trust": aiostreams_core::community::community_trust(),
                "listingToken": aiostreams_core::community::community_listing_token(),
            },
            "oidc": {
                "enabled": is_oidc_available(),
                "buttonLabel": GLOBAL_CONFIG.oidc.button_label,
                "autoRedirect": GLOBAL_CONFIG.oidc.auto_redirect,
                "localLoginEnabled": GLOBAL_CONFIG.oidc.allow_local_login,
            },
            "jellyfin": {
                "enabled": GLOBAL_CONFIG.jellyfin_enabled,
                "maxVersions": 0,
                "maxAppVersions": 0,
                "resolveOnOpen": false,
                "maxCatalogItems": 0,
                "maxLibraries": 0,
                "maxProfiles": 0,
                "pinSignIn": false,
                "maxTrackers": 0,
                "segments": { "enabled": false, "providers": [] },
            },
            "metadata": {
                "tmdb": {
                    "accessToken": GLOBAL_CONFIG.tmdb_access_token.is_some(),
                    "apiKey": GLOBAL_CONFIG.tmdb_api_key.is_some(),
                },
                "tvdb": {
                    "apiKey": GLOBAL_CONFIG.tvdb_api_key.is_some(),
                },
            },
            "remuxdb": { "enabled": aiostreams_core::remuxdb::remuxdb_enabled() },
            "regexAccess": { "level": "all", "patterns": [], "urls": [] },
            "selSyncAccess": { "level": "trusted", "trustedUrls": [] },
            "variants": { "access": "all", "max": 10, "maxWork": 100 },
            "healthChecks": { "access": "all", "max": 10, "minTtl": 60, "maxTimeout": 10000, "maxBytes": 1048576 },
            "forced": { "proxy": empty_proxy },
            "defaults": { "proxy": empty_proxy, "timeout": GLOBAL_CONFIG.default_timeout_ms },
            "presets": presets,
            "services": services,
            "limits": {
                "maxMergedCatalogSources": 20,
                "maxAddons": GLOBAL_CONFIG.max_addons,
                "maxStreamExpressions": GLOBAL_CONFIG.max_stream_expressions,
                "maxStreamExpressionsTotalCharacters": GLOBAL_CONFIG.max_stream_expression_length,
                "maxFailoverAttempts": 10,
                "maxParallelAttempts": 5,
                "maxBackgroundPings": 5,
                "maxLinkedAccounts": 5,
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

#[derive(Debug, Deserialize)]
struct GetUserQuery {
    raw: Option<String>,
}

async fn get_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<GetUserQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, password) = resolve_config_credentials(&state, &headers, false)
        .await?
        .ok_or_else(|| {
            ApiError::with_message(
                ErrorCode::MissingRequiredFields,
                "Authorization header (Basic) or config session is required",
            )
        })?;
    let mut user_data = if q.raw.as_deref() == Some("true") {
        state.db.get_user(&uuid, &password).await?
    } else {
        state.load_effective_user(&uuid, &password).await?
    };
    user_data.access_key = None;
    let encrypted_password = encrypt_string(&password, Some(&GLOBAL_CONFIG.secret_key))?;
    Ok(ApiResponse::ok(json!({
        "userData": user_data,
        "encryptedPassword": encrypted_password,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UserMutationRequest {
    config: UserData,
    password: Option<String>,
    uuid: Option<String>,
}

async fn create_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut req): Json<UserMutationRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let session = attach_session(&headers);
    if get_config_access_key().is_some() {
        let user = session.as_ref().ok_or_else(|| {
            ServerError(ApiError::new(ErrorCode::Unauthorized))
        })?;
        if !aiostreams_core::session_has_permission(user, Permission::CreateConfig) {
            return Err(ServerError(ApiError::with_message(
                ErrorCode::Forbidden,
                "Your account is not allowed to create configurations",
            )));
        }
    }
    inject_access_key(session.as_ref(), &mut req.config);
    assert_config_access_key(&req.config)?;

    let password = req.password.as_deref().ok_or_else(|| {
        ApiError::with_message(ErrorCode::MissingRequiredFields, "password is required")
    })?;
    let created = state.db.create_user(req.config, password).await?;
    Ok((StatusCode::CREATED, ApiResponse::ok(created)))
}

async fn update_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut req): Json<UserMutationRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let session = attach_session(&headers);
    let (uuid, password) = match resolve_config_credentials(&state, &headers, false).await? {
        Some(creds) => creds,
        None => {
            let u = req.uuid.clone().ok_or_else(|| {
                ApiError::with_message(ErrorCode::MissingRequiredFields, "uuid is required")
            })?;
            let p = req.password.clone().ok_or_else(|| {
                ApiError::with_message(ErrorCode::MissingRequiredFields, "password is required")
            })?;
            (u, p)
        }
    };
    inject_access_key(session.as_ref(), &mut req.config);
    assert_config_access_key(&req.config)?;
    let creds = state.db.update_user(&uuid, &password, req.config.clone()).await?;
    req.config.access_key = None;
    req.config.uuid = Some(uuid.clone());
    req.config.encrypted_password = Some(creds.encrypted_password.clone());
    Ok(ApiResponse::ok(json!({
        "uuid": uuid,
        "encryptedPassword": creds.encrypted_password,
        "userData": req.config,
    })))
}

async fn delete_user(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, password) = parse_basic_auth(&headers).ok_or_else(|| {
        ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "Authorization header (Basic) is required",
        )
    })?;
    state.db.delete_user(&uuid, &password).await?;
    Ok(ApiResponse::<Value>::ok_detail("User deleted", None))
}

#[derive(Debug, Deserialize)]
struct CreateConfigSessionRequest {
    remember: Option<bool>,
}

async fn create_user_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Option<Json<CreateConfigSessionRequest>>,
) -> Result<Response, ServerError> {
    if !GLOBAL_CONFIG.config_sessions_enabled {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Remembered sign-ins are disabled on this instance",
        )));
    }
    let (uuid, password) = parse_basic_auth(&headers).ok_or_else(|| {
        ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "Authorization header (Basic) is required",
        )
    })?;
    state.db.verify_user(&uuid, &password).await?;

    if let Some(prev) = read_cookie(&headers, CONFIG_SESSION_COOKIE) {
        let _ = state.db.delete_config_session(&prev).await;
    }

    let remember = body.and_then(|b| b.0.remember).unwrap_or(false);
    let sess = state
        .db
        .create_config_session(
            &uuid,
            &password,
            remember,
            GLOBAL_CONFIG.config_session_ttl_seconds,
            GLOBAL_CONFIG.config_session_max_ttl_seconds,
        )
        .await?;

    let mut resp_headers = HeaderMap::new();
    set_config_session_cookie(
        &headers,
        &mut resp_headers,
        &sess.token,
        sess.remembered,
        sess.expires_at,
    );

    Ok((
        StatusCode::OK,
        resp_headers,
        ApiResponse::ok_detail(
            "Session created successfully",
            Some(json!({
                "uuid": sess.uuid,
                "remembered": sess.remembered,
                "expiresAt": sess.expires_at,
            })),
        ),
    )
        .into_response())
}

async fn delete_user_session(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    if let Some(tok) = read_cookie(&headers, CONFIG_SESSION_COOKIE) {
        let _ = state.db.delete_config_session(&tok).await;
    }
    let mut resp_headers = HeaderMap::new();
    clear_config_session_cookie(&mut resp_headers);
    Ok((StatusCode::NO_CONTENT, resp_headers).into_response())
}

async fn delete_all_user_sessions(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    let (uuid, password) = resolve_config_credentials(&state, &headers, false)
        .await?
        .ok_or_else(|| {
            ApiError::with_message(
                ErrorCode::MissingRequiredFields,
                "Authorization header (Basic) or a session is required",
            )
        })?;
    state.db.verify_user(&uuid, &password).await?;
    let count = state.db.delete_all_config_sessions(&uuid).await?;
    let mut resp_headers = HeaderMap::new();
    clear_config_session_cookie(&mut resp_headers);
    Ok((
        StatusCode::OK,
        resp_headers,
        ApiResponse::ok_detail("Signed out on all devices", Some(json!({ "count": count }))),
    )
        .into_response())
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChangePasswordRequest {
    new_password: Option<String>,
}

async fn change_user_password(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ChangePasswordRequest>,
) -> Result<Response, ServerError> {
    let (uuid, old_password) = parse_basic_auth(&headers).ok_or_else(|| {
        ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "Authorization header (Basic) is required",
        )
    })?;
    let new_password = req.new_password.as_deref().ok_or_else(|| {
        ApiError::with_message(ErrorCode::MissingRequiredFields, "newPassword is required")
    })?;
    let creds = state
        .db
        .change_user_password(&uuid, &old_password, new_password)
        .await?;
    let mut resp_headers = HeaderMap::new();
    clear_config_session_cookie(&mut resp_headers);
    Ok((
        StatusCode::OK,
        resp_headers,
        ApiResponse::ok_detail("Password changed successfully", Some(creds)),
    )
        .into_response())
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
struct CryptoPayloadRequest {
    data: Value,
}

async fn encrypt_user_payload(
    Json(req): Json<CryptoPayloadRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let raw = match req.data {
        Value::String(s) => s,
        other => serde_json::to_string(&other)
            .map_err(|e| ApiError::with_message(ErrorCode::BadRequest, e.to_string()))?,
    };
    let encrypted = encrypt_string(&raw, Some(&GLOBAL_CONFIG.secret_key))?;
    Ok(ApiResponse::ok(json!({ "encrypted": encrypted })))
}

async fn decrypt_user_payload(
    Json(req): Json<CryptoPayloadRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let raw = req.data.as_str().ok_or_else(|| {
        ApiError::with_message(ErrorCode::BadRequest, "data string is required")
    })?;
    let decrypted = decrypt_string(raw, Some(&GLOBAL_CONFIG.secret_key))?;
    let parsed = serde_json::from_str::<Value>(&decrypted).unwrap_or(Value::String(decrypted));
    Ok(ApiResponse::ok(json!({ "decrypted": parsed })))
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
        filename: Some(
            "Sample.Movie.2024.2160p.UHD.BluRay.REMUX.DV.HDR10.TrueHD.Atmos.7.1.HEVC-FraMeSToR.mkv"
                .to_string(),
        ),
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
    Path((token, filename)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    use aiostreams_core::crypto::generate_uuid;
    use aiostreams_core::dashboard_store::StreamHistoryItem;
    use aiostreams_core::telemetry::STREAM_TRACKER;
    use chrono::Utc;
    use futures::StreamExt;
    use std::sync::atomic::Ordering;

    let (auth_user, payload) = BuiltinProxy::decode_token(&token)?;
    let target_key = payload
        .url
        .split('?')
        .next()
        .unwrap_or(&payload.url)
        .to_string();
    if let Some(ban) = STREAM_TRACKER.is_banned(&auth_user.username, &target_key) {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            ban.reason.unwrap_or_else(|| "Stream access blocked".to_string()),
        )));
    }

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

    let is_initial_range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .is_none_or(|r| r.starts_with("bytes=0-"));
    if is_initial_range && !filename.is_empty() {
        aiostreams_core::media_info::MEDIA_INFO_PROBER.queue_background_probe(
            aiostreams_core::media_info::ProbeRequest {
                url: payload.url.clone(),
                release_key: None,
                file: Some(filename.clone()),
                path: Some("stremio".to_string()),
                kind: Some("torrent".to_string()),
                reader: Some("http".to_string()),
                origin: Some("local".to_string()),
                title: None,
                size: upstream.content_length().map(|n| n as i64),
            },
            payload.request_headers.clone(),
        );
    }

    let status =
        StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let content_len = upstream.content_length().unwrap_or(0);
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

    let client_ip = headers
        .get("x-forwarded-for")
        .or_else(|| headers.get("x-real-ip"))
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(',').next().unwrap_or(s).trim().to_string());
    let session_id = generate_uuid();
    let cancelled = STREAM_TRACKER.start_session(
        session_id.clone(),
        "proxy",
        &auth_user.username,
        client_ip,
        &target_key,
        if filename.is_empty() {
            payload.filename.clone()
        } else {
            Some(filename)
        },
        Some(target_key.clone()),
        content_len,
        0,
    );

    struct StreamCleanupGuard {
        session_id: String,
        db: aiostreams_core::Database,
    }
    impl Drop for StreamCleanupGuard {
        fn drop(&mut self) {
            if let Some((sess, reason)) = STREAM_TRACKER.finish_session(&self.session_id) {
                let db = self.db.clone();
                let item = StreamHistoryItem {
                    id: sess.id,
                    transport: sess.transport,
                    username: sess.username,
                    client_ip: sess.client_ip,
                    target_key: sess.target_key,
                    filename: sess.filename,
                    display_url: sess.display_url,
                    size: sess.size,
                    bytes_served: sess.bytes_served,
                    requests: sess.requests,
                    started_at: sess.started_at,
                    last_seen_at: sess.last_seen_at,
                    ended_at: Utc::now().timestamp_millis(),
                    end_reason: reason.to_string(),
                    instance_id: sess.instance_id,
                };
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    handle.spawn(async move {
                        db.record_stream_history(item).await;
                    });
                }
            }
        }
    }

    let guard = std::sync::Arc::new(StreamCleanupGuard {
        session_id: session_id.clone(),
        db: state.db.clone(),
    });
    let tracked_stream = upstream.bytes_stream().map(move |chunk| {
        let _keep_alive = &guard;
        if cancelled.load(Ordering::Relaxed) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "Stream stopped by administrator",
            ));
        }
        match chunk {
            Ok(bytes) => {
                STREAM_TRACKER.record_bytes(&session_id, bytes.len());
                Ok(bytes)
            }
            Err(e) => Err(std::io::Error::other(e.to_string())),
        }
    });

    let body = Body::from_stream(tracked_stream);
    builder.body(body).map_err(|e| {
        ServerError(ApiError::with_message(
            ErrorCode::InternalServerError,
            e.to_string(),
        ))
    })
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProxyIpQuery {
    id: Option<String>,
    url: Option<String>,
    credentials: Option<String>,
}

async fn proxy_public_ip(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ProxyIpQuery>,
) -> Result<impl IntoResponse, ServerError> {
    if GLOBAL_CONFIG.auth_required {
        let _ = require_permission_api(&headers, Permission::Proxy)?;
    }
    let cfg = StreamProxyConfig {
        enabled: Some(true),
        id: q.id,
        url: q.url,
        credentials: q.credentials,
        ..Default::default()
    };
    let proxy = create_proxy(cfg)?;
    let ip = proxy.get_public_ip(&state.http).await?;
    Ok(ApiResponse::ok(json!({ "ip": ip })))
}

async fn resolve_user_data_from_inputs(
    state: &AppState,
    headers: &HeaderMap,
    uuid: Option<String>,
    password: Option<String>,
    user_data: Option<UserData>,
) -> Result<UserData, ServerError> {
    if let Some(ud) = user_data {
        return Ok(ud);
    }
    if let Some((u, p)) = parse_basic_auth(headers) {
        return state
            .load_effective_user(&u, &p)
            .await
            .map_err(ServerError);
    }
    if let (Some(u), Some(p)) = (uuid, password) {
        return state
            .load_effective_user(&u, &p)
            .await
            .map_err(ServerError);
    }
    Err(ServerError(ApiError::with_message(
        ErrorCode::MissingRequiredFields,
        "Either userData or uuid+password / Basic auth is required",
    )))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SearchApiQuery {
    #[serde(rename = "type")]
    media_type: String,
    id: String,
    uuid: Option<String>,
    password: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SearchApiBody {
    #[serde(rename = "type")]
    media_type: String,
    id: String,
    uuid: Option<String>,
    password: Option<String>,
    user_data: Option<UserData>,
}

async fn run_search(
    _state: &AppState,
    user_data: UserData,
    media_type: &str,
    id: &str,
) -> Result<Response, ServerError> {
    if !GLOBAL_CONFIG.enable_search_api {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Search API is disabled on this instance",
        )));
    }
    let mut engine = AioStreams::new(
        user_data,
        AioStreamsOptions {
            skip_failed_addons: true,
            bypass_manifest_cache: false,
        },
    );
    engine.initialise().await?;
    let res = engine.get_streams(id, media_type).await?;
    let payload = transform_search_api_streams(&res, 0);
    Ok(ApiResponse::ok(payload).into_response())
}

async fn search_api_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<SearchApiQuery>,
) -> Result<Response, ServerError> {
    let ud = resolve_user_data_from_inputs(&state, &headers, q.uuid, q.password, None).await?;
    run_search(&state, ud, &q.media_type, &q.id).await
}

async fn search_api_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SearchApiBody>,
) -> Result<Response, ServerError> {
    let ud = resolve_user_data_from_inputs(
        &state,
        &headers,
        body.uuid,
        body.password,
        body.user_data,
    )
    .await?;
    run_search(&state, ud, &body.media_type, &body.id).await
}

#[derive(Debug, Deserialize)]
struct CatalogsQuery {
    uuid: Option<String>,
    password: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CatalogsBody {
    uuid: Option<String>,
    password: Option<String>,
    user_data: Option<UserData>,
}

async fn list_catalogs_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<CatalogsQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let ud = resolve_user_data_from_inputs(&state, &headers, q.uuid, q.password, None).await?;
    let mut engine = AioStreams::new(
        ud,
        AioStreamsOptions {
            skip_failed_addons: true,
            bypass_manifest_cache: false,
        },
    );
    engine.initialise().await?;
    Ok(ApiResponse::ok(engine.final_catalogs))
}

async fn list_catalogs_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CatalogsBody>,
) -> Result<impl IntoResponse, ServerError> {
    let ud = resolve_user_data_from_inputs(
        &state,
        &headers,
        body.uuid,
        body.password,
        body.user_data,
    )
    .await?;
    let mut engine = AioStreams::new(
        ud,
        AioStreamsOptions {
            skip_failed_addons: true,
            bypass_manifest_cache: false,
        },
    );
    engine.initialise().await?;
    Ok(ApiResponse::ok(engine.final_catalogs))
}

async fn list_templates(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let templates = TemplateManager::load_all(&state.http).await;
    Ok(ApiResponse::ok(templates))
}

async fn poster_redirect(
    Path(service): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Response, ServerError> {
    let id = params.get("id").map(|s| s.as_str()).ok_or_else(|| {
        ApiError::with_message(ErrorCode::MissingRequiredFields, "id query parameter required")
    })?;
    let media_type = params
        .get("type")
        .map(|s| s.as_str())
        .unwrap_or("movie");
    let api_key = params
        .get("apiKey")
        .or_else(|| params.get("url"))
        .map(|s| s.as_str())
        .ok_or_else(|| {
            ApiError::with_message(
                ErrorCode::MissingRequiredFields,
                "apiKey query parameter required",
            )
        })?;

    let svc = create_poster_service_from_params(&service, api_key, &params).ok_or_else(|| {
        ApiError::with_message(
            ErrorCode::BadRequest,
            format!("Invalid poster service '{service}'"),
        )
    })?;
    let poster_url = svc.get_poster_url(media_type, id).ok_or_else(|| {
        ApiError::with_message(
            ErrorCode::NotFound,
            format!("Could not generate poster URL for {media_type}/{id}"),
        )
    })?;
    Ok(Redirect::permanent(&poster_url).into_response())
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AnimeLookupQuery {
    id_type: String,
    id: String,
}

async fn anime_lookup(
    State(state): State<AppState>,
    Query(q): Query<AnimeLookupQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let parsed_type = match q.id_type.to_lowercase().as_str() {
        "imdb" | "imdb_id" => IdType::ImdbId,
        "mal" | "mal_id" => IdType::MalId,
        "anilist" | "anilist_id" => IdType::AnilistId,
        "kitsu" | "kitsu_id" => IdType::KitsuId,
        "anidb" | "anidb_id" => IdType::AnidbId,
        "tvdb" | "thetvdb_id" => IdType::ThetvdbId,
        "tmdb" | "themoviedb_id" => IdType::ThemoviedbId,
        "animeplanet" | "anime-planet_id" => IdType::AnimePlanetId,
        _ => {
            return Err(ServerError(ApiError::with_message(
                ErrorCode::BadRequest,
                format!("Unsupported idType: {}", q.id_type),
            )))
        }
    };
    let svc = MetadataService::new(
        state.http.clone(),
        GLOBAL_CONFIG.tmdb_api_key.clone(),
        GLOBAL_CONFIG.tmdb_access_token.clone(),
    );
    let entry = svc.lookup_anime_entry(parsed_type, &q.id).await;
    let mappings = entry.as_ref().map(anime_entry_to_json_map);
    Ok(ApiResponse::ok(json!({
        "entry": entry,
        "mappings": mappings,
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SyncResolveRequest {
    urls: Vec<String>,
    #[serde(rename = "type")]
    sync_type: Option<String>,
}

async fn sync_resolve(
    State(state): State<AppState>,
    Json(req): Json<SyncResolveRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let mode = req.sync_type.as_deref().unwrap_or("regex");
    let resp = if mode == "sel" || mode == "streamExpression" {
        let (expressions, errors) = resolve_synced_sel(&state.http, &req.urls).await;
        SyncResolveResponse {
            patterns: None,
            expressions: Some(expressions),
            errors: if errors.is_empty() { None } else { Some(errors) },
        }
    } else {
        let (patterns, errors) = resolve_synced_regex(&state.http, &req.urls).await;
        SyncResolveResponse {
            patterns: Some(patterns),
            expressions: None,
            errors: if errors.is_empty() { None } else { Some(errors) },
        }
    };
    Ok(ApiResponse::ok(resp))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DebridCheckRequest {
    service: String,
    api_key: String,
    hashes: Vec<String>,
}

async fn debrid_check(
    State(state): State<AppState>,
    Json(req): Json<DebridCheckRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let svc = get_debrid_service(
        &req.service,
        req.api_key,
        state.http.clone(),
        GLOBAL_CONFIG.stremthru_url.clone(),
    )
    .ok_or_else(|| {
        ApiError::with_message(
            ErrorCode::BadRequest,
            format!("Unsupported debrid service '{}'", req.service),
        )
    })?;
    let map = svc.check_magnets(&req.hashes).await?;
    let checked: Vec<Value> = req
        .hashes
        .iter()
        .map(|h| {
            let entry = map.get(&h.to_lowercase());
            json!({
                "hash": h.to_lowercase(),
                "cached": entry.map(|e| e.cached).unwrap_or(false),
                "files": entry.map(|e| &e.files),
            })
        })
        .collect();
    Ok(ApiResponse::ok(json!({ "checked": checked })))
}

async fn debrid_playback_no_filename(
    state: State<AppState>,
    Path((store_auth, fallback_key, file_info, metadata_id)): Path<(
        String,
        String,
        String,
        String,
    )>,
) -> Result<Response, ServerError> {
    debrid_playback(
        state,
        Path((
            store_auth,
            fallback_key,
            file_info,
            metadata_id,
            "video.mkv".to_string(),
        )),
    )
    .await
}

async fn debrid_playback(
    State(state): State<AppState>,
    Path((store_auth_enc, fallback_key_enc, file_info_enc, metadata_id, filename)): Path<(
        String,
        String,
        String,
        String,
        String,
    )>,
) -> Result<Response, ServerError> {
    let store_auth = decode_store_auth(&store_auth_enc)?;
    let file_info = decode_file_info(&file_info_enc)?;
    let fallback_key = if fallback_key_enc.is_empty() || fallback_key_enc == "none" {
        None
    } else {
        Some(fallback_key_enc)
    };

    let parsed = ParsedPlaybackUrl {
        store_auth,
        fallback_key,
        file_info,
        metadata_id,
        filename,
    };

    let target_url = run_play_chain(
        &state.http,
        &parsed,
        GLOBAL_CONFIG.stremthru_url.clone(),
        false,
    )
    .await?;

    if !target_url.contains("/api/v1/proxy/") {
        let (rk, kind, sz) = match &parsed.file_info {
            aiostreams_core::debrid::FileInfo::Torrent { hash, size, .. } => (
                Some(format!("btih:{}", hash.to_ascii_lowercase())),
                "torrent".to_string(),
                size.map(|n| n as i64),
            ),
            aiostreams_core::debrid::FileInfo::Usenet { hash, size, .. } => (
                hash.as_ref().map(|h| format!("nh1:{}", h.to_ascii_lowercase())),
                "usenet".to_string(),
                size.map(|n| n as i64),
            ),
        };
        aiostreams_core::media_info::MEDIA_INFO_PROBER.queue_background_probe(
            aiostreams_core::media_info::ProbeRequest {
                url: target_url.clone(),
                release_key: rk,
                file: Some(parsed.filename.clone()),
                path: Some("stremio".to_string()),
                kind: Some(kind),
                reader: Some("http".to_string()),
                origin: Some("local".to_string()),
                title: None,
                size: sz,
            },
            None,
        );
    }

    Ok(Redirect::temporary(&target_url).into_response())
}

#[derive(Debug, Deserialize)]
struct NabQuery {
    t: Option<String>,
    q: Option<String>,
    imdbid: Option<String>,
    season: Option<String>,
    ep: Option<String>,
    uuid: Option<String>,
    password: Option<String>,
    apikey: Option<String>,
}

async fn torznab_endpoint(
    state: State<AppState>,
    headers: HeaderMap,
    Query(q): Query<NabQuery>,
) -> Result<Response, ServerError> {
    nab_handler(state, headers, q, false).await
}

async fn newznab_endpoint(
    state: State<AppState>,
    headers: HeaderMap,
    Query(q): Query<NabQuery>,
) -> Result<Response, ServerError> {
    nab_handler(state, headers, q, true).await
}

async fn nab_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    q: NabQuery,
    is_newznab: bool,
) -> Result<Response, ServerError> {
    if !GLOBAL_CONFIG.enable_nab_api {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Torznab/Newznab API is disabled on this instance",
        )));
    }
    let mode = q.t.as_deref().unwrap_or("caps");
    if mode == "caps" {
        let xml = build_nab_caps_xml(is_newznab);
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
            .body(Body::from(xml))
            .map_err(|e| {
                ServerError(ApiError::with_message(
                    ErrorCode::InternalServerError,
                    e.to_string(),
                ))
            });
    }

    let (uuid, pass) = match (q.uuid, q.password.or(q.apikey)) {
        (Some(u), Some(p)) => (u, p),
        _ => parse_basic_auth(&headers).ok_or_else(|| {
            ApiError::with_message(
                ErrorCode::Unauthorized,
                "Provide uuid + password/apikey or Basic auth",
            )
        })?,
    };
    let ud = state.load_effective_user(&uuid, &pass).await?;
    let mut engine = AioStreams::new(
        ud,
        AioStreamsOptions {
            skip_failed_addons: true,
            bypass_manifest_cache: false,
        },
    );
    engine.initialise().await?;

    let media_type = match mode {
        "movie" => "movie",
        "tvsearch" => "series",
        _ => {
            if q.season.is_some() || q.ep.is_some() {
                "series"
            } else {
                "movie"
            }
        }
    };
    let raw_id = if let Some(ref imdb) = q.imdbid {
        let normalized = if imdb.starts_with("tt") {
            imdb.clone()
        } else {
            format!("tt{imdb}")
        };
        if let (Some(s), Some(e)) = (&q.season, &q.ep) {
            format!("{normalized}:{s}:{e}")
        } else {
            normalized
        }
    } else if let Some(ref text) = q.q {
        text.clone()
    } else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "imdbid or q parameter required",
        )));
    };

    let res = engine.get_streams(&raw_id, media_type).await?;
    let xml = build_nab_search_xml(&res.data.streams, is_newznab, &GLOBAL_CONFIG.base_url);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
        .body(Body::from(xml))
        .map_err(|e| {
            ServerError(ApiError::with_message(
                ErrorCode::InternalServerError,
                e.to_string(),
            ))
        })
}
