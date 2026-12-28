use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::{Duration, Instant};

use aiostreams_core::auth::check_auth_token;
use aiostreams_core::config::GLOBAL_CONFIG;
use aiostreams_core::constants::AIOSTREAMS_VERSION;
use aiostreams_core::crypto::{decrypt_string, encrypt_string};
use aiostreams_core::dashboard_store::MAX_PROFILES_PER_OWNER;
use aiostreams_core::proxy::{BuiltinProxy, ProxyStreamInput, StreamProxy};
use aiostreams_core::{ApiError, ErrorCode, Permission, StreamProxyConfig, UserData};

use crate::auth_middleware::{attach_session, parse_basic_auth, resolve_config_credentials};
use crate::state::{ApiResponse, AppState, ServerError};

// ============================================================================
// Profiles (/api/v1/profiles)
// ============================================================================

pub fn profiles_router() -> Router<AppState> {
    Router::new()
        .route("/", get(list_profiles).post(save_profile))
        .route("/{id}", patch(update_profile).delete(delete_profile))
        .route("/{id}/open", post(open_profile))
}

async fn list_profiles(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ServerError> {
    let user = attach_session(&headers)
        .ok_or_else(|| ServerError(ApiError::new(ErrorCode::Unauthorized)))?;
    let profiles = state.db.list_profiles(&user.username).await?;
    Ok(ApiResponse::ok(json!({
        "profiles": profiles,
        "limit": MAX_PROFILES_PER_OWNER,
    })))
}

#[derive(Debug, Deserialize)]
struct SaveProfileBody {
    uuid: Option<String>,
    password: Option<String>,
    label: Option<String>,
}

async fn save_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<SaveProfileBody>,
) -> Result<Response, ServerError> {
    let user = attach_session(&headers)
        .ok_or_else(|| ServerError(ApiError::new(ErrorCode::Unauthorized)))?;
    let (Some(raw_uuid), Some(password)) = (body.uuid, body.password) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "uuid and password are required",
        )));
    };
    let uuid = raw_uuid.trim().to_string();
    let _ = state.db.get_user(&uuid, &password).await?;
    let enc_pw = encrypt_string(&password, None)?;
    let default_lbl = uuid.chars().take(8).collect::<String>();
    let label = body
        .label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_lbl);
    let profile = state
        .db
        .save_profile(&user.username, &uuid, &enc_pw, label)
        .await?;
    Ok((
        StatusCode::CREATED,
        ApiResponse::ok_detail("Configuration saved", Some(json!({ "profile": profile }))),
    )
        .into_response())
}

#[derive(Debug, Deserialize)]
struct UpdateProfileBody {
    label: Option<String>,
    alias: Option<Value>,
}

async fn update_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<UpdateProfileBody>,
) -> Result<impl IntoResponse, ServerError> {
    let user = attach_session(&headers)
        .ok_or_else(|| ServerError(ApiError::new(ErrorCode::Unauthorized)))?;
    let alias = match body.alias {
        None => None,
        Some(Value::Null) => Some(None),
        Some(Value::String(s)) if s.trim().is_empty() => Some(None),
        Some(Value::String(s)) => Some(Some(s.trim().to_ascii_lowercase())),
        _ => {
            return Err(ServerError(ApiError::with_message(
                ErrorCode::BadRequest,
                "Invalid alias",
            )))
        }
    };
    let label = body
        .label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let Some(profile) = state
        .db
        .update_profile(&user.username, &id, label, alias)
        .await?
    else {
        return Err(ServerError(ApiError::new(ErrorCode::UserInvalidDetails)));
    };
    Ok(ApiResponse::ok_detail(
        "Saved configuration updated",
        Some(json!({ "profile": profile })),
    ))
}

async fn delete_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let user = attach_session(&headers)
        .ok_or_else(|| ServerError(ApiError::new(ErrorCode::Unauthorized)))?;
    if !state.db.delete_profile(&user.username, &id).await? {
        return Err(ServerError(ApiError::new(ErrorCode::UserInvalidDetails)));
    }
    Ok(ApiResponse::ok_detail(
        "Saved configuration removed",
        Some(json!({ "deleted": true })),
    ))
}

async fn open_profile(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Response, ServerError> {
    let user = attach_session(&headers)
        .ok_or_else(|| ServerError(ApiError::new(ErrorCode::Unauthorized)))?;
    let Some((uuid, enc_pw)) = state.db.open_profile_secret(&user.username, &id).await? else {
        return Err(ServerError(ApiError::new(ErrorCode::UserInvalidDetails)));
    };
    let Ok(password) = decrypt_string(&enc_pw, None) else {
        state.db.mark_profile_broken(&user.username, &id).await;
        return Err(ServerError(ApiError::with_message(
            ErrorCode::EncryptionError,
            "This saved configuration can no longer be opened. Save it again with its password.",
        )));
    };
    if state.db.get_user(&uuid, &password).await.is_err() {
        state.db.mark_profile_broken(&user.username, &id).await;
        return Err(ServerError(ApiError::with_message(
            ErrorCode::UserInvalidDetails,
            "The password for this saved configuration has changed. Save it again with the new password.",
        )));
    }
    let body = ApiResponse::ok(json!({
        "uuid": uuid,
        "password": password,
        "encryptedPassword": enc_pw,
    }));
    Ok((
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        body,
    )
        .into_response())
}

// ============================================================================
// Linked Accounts (/api/v1/linked-accounts)
// ============================================================================

pub fn linked_accounts_router() -> Router<AppState> {
    Router::new()
        .route("/platforms", get(linked_platforms))
        .route("/", get(list_linked).post(create_linked))
        .route("/probe", post(probe_linked))
        .route("/push", post(push_all_linked))
        .route("/{id}", patch(patch_linked).delete(delete_linked))
        .route("/{id}/push", post(push_one_linked))
}

async fn resolve_authed_uuid(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String), ServerError> {
    let Some((uuid, pw)) = resolve_config_credentials(state, headers, false).await? else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "Authorization header (Basic) or config session is required",
        )));
    };
    let _ = state.db.get_user(&uuid, &pw).await?;
    Ok((uuid, pw))
}

async fn linked_platforms() -> impl IntoResponse {
    ApiResponse::ok(json!([
        {
            "id": "stremio",
            "name": "Stremio",
            "description": "Push installed addon manifests directly to a Stremio account.",
            "fields": [
                { "key": "authKey", "label": "Stremio AuthKey", "type": "password", "required": true }
            ]
        },
        {
            "id": "aiomanager",
            "name": "AIOManager",
            "description": "Sync addon URLs to a self-hosted AIOManager instance.",
            "fields": [
                { "key": "instanceUrl", "label": "Instance URL", "type": "text", "required": true },
                { "key": "apiKey", "label": "API Key", "type": "password", "required": true }
            ]
        }
    ]))
}

async fn list_linked(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, _) = resolve_authed_uuid(&state, &headers).await?;
    let list = state.db.list_linked_accounts(&uuid).await?;
    Ok(ApiResponse::ok(list))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProbeLinkedBody {
    platform: String,
    instance_url: Option<String>,
}

async fn probe_linked(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ProbeLinkedBody>,
) -> Result<impl IntoResponse, ServerError> {
    let _ = resolve_authed_uuid(&state, &headers).await?;
    let url = if body.platform == "stremio" {
        "https://api.strem.io".to_string()
    } else {
        body.instance_url.unwrap_or_default()
    };
    let ok = if url.is_empty() {
        false
    } else {
        state
            .http
            .get(&url)
            .timeout(Duration::from_secs(6))
            .send()
            .await
            .is_ok()
    };
    Ok(ApiResponse::ok(json!({ "reachable": ok, "platform": body.platform })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateLinkedBody {
    platform: String,
    input: Value,
    manifest_urls: Vec<String>,
    label: Option<String>,
}

async fn create_linked(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateLinkedBody>,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, _) = resolve_authed_uuid(&state, &headers).await?;
    let label = body
        .label
        .unwrap_or_else(|| body.platform.to_ascii_uppercase());
    let acc = state
        .db
        .create_linked_account(
            &uuid,
            &body.platform,
            &label,
            None,
            body.input,
            body.manifest_urls,
        )
        .await?;
    Ok(ApiResponse::ok(acc))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PatchLinkedBody {
    label: Option<String>,
    auto_push: Option<bool>,
    manifest_urls: Option<Vec<String>>,
}

async fn patch_linked(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<PatchLinkedBody>,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, _) = resolve_authed_uuid(&state, &headers).await?;
    let Some(updated) = state
        .db
        .update_linked_account(&uuid, &id, body.label, body.auto_push, body.manifest_urls)
        .await?
    else {
        return Err(ServerError(ApiError::new(ErrorCode::NotFound)));
    };
    Ok(ApiResponse::ok(updated))
}

async fn delete_linked(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, _) = resolve_authed_uuid(&state, &headers).await?;
    let unlinked = state.db.delete_linked_account(&uuid, &id).await?;
    Ok(ApiResponse::ok(json!({ "unlinked": unlinked })))
}

async fn do_push_linked(state: &AppState, user_uuid: &str, id: &str) -> Result<Value, ApiError> {
    let Some((platform, creds, urls)) = state.db.get_linked_account_secret(user_uuid, id).await?
    else {
        return Err(ApiError::new(ErrorCode::NotFound));
    };
    if platform == "stremio" {
        let auth_key = creds.get("authKey").and_then(|v| v.as_str()).unwrap_or("");
        if auth_key.is_empty() {
            return Err(ApiError::with_message(
                ErrorCode::BadRequest,
                "Missing Stremio authKey",
            ));
        }
        let mut addons = Vec::new();
        for u in &urls {
            if let Ok(resp) = state.http.get(u).timeout(Duration::from_secs(10)).send().await {
                if let Ok(manifest) = resp.json::<Value>().await {
                    addons.push(json!({ "transportUrl": u, "manifest": manifest }));
                }
            }
        }
        let push_resp = state
            .http
            .post("https://api.strem.io/api/addonCollectionSet")
            .json(&json!({ "type": "AddonCollectionSet", "authKey": auth_key, "addons": addons }))
            .timeout(Duration::from_secs(12))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let ok = push_resp.status().is_success();
        let status_lbl = if ok { "ok" } else { "error" };
        state.db.mark_linked_account_pushed(id, status_lbl).await;
        return Ok(json!({ "id": id, "ok": ok, "pushed": addons.len() }));
    }
    if platform == "aiomanager" {
        let base = creds
            .get("instanceUrl")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim_end_matches('/');
        let api_key = creds.get("apiKey").and_then(|v| v.as_str()).unwrap_or("");
        if base.is_empty() {
            return Err(ApiError::with_message(
                ErrorCode::BadRequest,
                "Missing AIOManager instanceUrl",
            ));
        }
        let resp = state
            .http
            .post(format!("{base}/api/v1/addons"))
            .bearer_auth(api_key)
            .json(&json!({ "manifestUrls": urls }))
            .timeout(Duration::from_secs(12))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let ok = resp.status().is_success();
        state
            .db
            .mark_linked_account_pushed(id, if ok { "ok" } else { "error" })
            .await;
        return Ok(json!({ "id": id, "ok": ok, "pushed": urls.len() }));
    }
    state.db.mark_linked_account_pushed(id, "ok").await;
    Ok(json!({ "id": id, "ok": true, "pushed": urls.len() }))
}

async fn push_one_linked(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, _) = resolve_authed_uuid(&state, &headers).await?;
    Ok(ApiResponse::ok(do_push_linked(&state, &uuid, &id).await?))
}

async fn push_all_linked(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, _) = resolve_authed_uuid(&state, &headers).await?;
    let list = state.db.list_linked_accounts(&uuid).await?;
    let mut results = Vec::new();
    for acc in list {
        if let Some(id) = acc.get("id").and_then(|v| v.as_str()) {
            let r = do_push_linked(&state, &uuid, id).await?;
            results.push(r);
        }
    }
    Ok(ApiResponse::ok(results))
}

// ============================================================================
// Reports & GDrive OAuth & Proxy Generate & Extra User Endpoints
// ============================================================================

pub fn reports_router() -> Router<AppState> {
    Router::new().route("/", post(submit_report))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SubmitReportBody {
    platform: Option<String>,
    app_version: Option<String>,
    summary: Option<String>,
    details: Option<Value>,
    origin: Option<String>,
}

async fn submit_report(
    State(state): State<AppState>,
    Json(body): Json<SubmitReportBody>,
) -> Result<impl IntoResponse, ServerError> {
    if !GLOBAL_CONFIG.allow_app_reports {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "This server takes no reports from other servers",
        )));
    }
    let (Some(platform), Some(summary)) = (body.platform, body.summary) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "A report needs a platform and a summary",
        )));
    };
    let code = state
        .db
        .create_app_report(
            &platform,
            body.app_version,
            &summary,
            body.details.unwrap_or_else(|| json!({})),
            body.origin,
        )
        .await?;
    Ok(ApiResponse::ok(json!({ "code": code })))
}

#[derive(Debug, Deserialize)]
pub struct GDriveExchangeBody {
    code: Option<String>,
}

pub async fn gdrive_oauth_exchange(
    State(state): State<AppState>,
    Json(body): Json<GDriveExchangeBody>,
) -> Result<impl IntoResponse, ServerError> {
    let Some(code) = body.code.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "Code is required",
        )));
    };
    let (Some(cid), Some(csec)) = (
        GLOBAL_CONFIG.google_client_id.as_deref(),
        GLOBAL_CONFIG.google_client_secret.as_deref(),
    ) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::InternalServerError,
            "GOOGLE_CLIENT_ID and GOOGLE_CLIENT_SECRET are not configured",
        )));
    };
    let redirect = GLOBAL_CONFIG
        .google_redirect_uri
        .clone()
        .unwrap_or_else(|| format!("{}/oauth/callback/gdrive", GLOBAL_CONFIG.base_url));
    let resp = state
        .http
        .post("https://oauth2.googleapis.com/token")
        .form(&[
            ("code", code),
            ("client_id", cid),
            ("client_secret", csec),
            ("redirect_uri", redirect.as_str()),
            ("grant_type", "authorization_code"),
        ])
        .timeout(Duration::from_secs(12))
        .send()
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
    let val = resp
        .json::<Value>()
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
    if let Some(err) = val.get("error").and_then(|v| v.as_str()) {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::UpstreamError,
            format!("Google OAuth error: {err}"),
        )));
    }
    Ok(ApiResponse::ok(json!({
        "accessToken": val.get("access_token"),
        "refreshToken": val.get("refresh_token"),
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyGenerateBody {
    url: String,
    filename: Option<String>,
    request_headers: Option<HashMap<String, String>>,
    response_headers: Option<HashMap<String, String>>,
}

pub async fn proxy_generate(
    Json(body): Json<ProxyGenerateBody>,
) -> Result<impl IntoResponse, ServerError> {
    let proxy = BuiltinProxy::new(StreamProxyConfig {
        enabled: Some(true),
        id: Some("builtin".to_string()),
        url: Some(GLOBAL_CONFIG.base_url.clone()),
        public_url: Some(GLOBAL_CONFIG.base_url.clone()),
        credentials: Some("public:public".to_string()),
        public_ip: None,
        proxied_addons: None,
        proxied_services: None,
    })?;
    let mut urls = proxy
        .generate_urls(&[ProxyStreamInput {
            url: body.url,
            filename: body.filename,
            request_headers: body.request_headers,
            response_headers: body.response_headers,
        }])
        .await?;
    let url = urls.pop().unwrap_or_default();
    Ok(Json(json!({ "proxified_url": url })))
}

pub async fn user_verify(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ServerError> {
    let Some((uuid, password)) = parse_basic_auth(&headers) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "Authorization header (Basic) is required",
        )));
    };
    state.db.verify_user(&uuid, &password).await?;
    let created_at = state
        .db
        .admin_get_user(&uuid)
        .await?
        .and_then(|v| v.get("createdAt").and_then(|c| c.as_str()).map(str::to_string))
        .unwrap_or_else(|| Utc::now().to_rfc3339());
    Ok(ApiResponse::ok_detail(
        "Credentials verified successfully",
        Some(json!({ "uuid": uuid, "createdAt": created_at })),
    ))
}

#[derive(Debug, Deserialize)]
pub struct UserAnalyticsQuery {
    range: Option<String>,
}

pub async fn user_analytics(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<UserAnalyticsQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, _) = resolve_authed_uuid(&state, &headers).await?;
    if !GLOBAL_CONFIG.analytics_enabled || !GLOBAL_CONFIG.user_analytics_enabled {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Per-user analytics is disabled by the instance owner.",
        )));
    }
    let data = state
        .db
        .user_analytics_breakdown(&uuid, q.range.as_deref().unwrap_or("7d"))
        .await?;
    Ok(ApiResponse::ok(data))
}

pub async fn user_client_agents(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, _) = resolve_authed_uuid(&state, &headers).await?;
    let list = state.db.list_client_agents(&uuid).await?;
    Ok(ApiResponse::ok(list))
}

pub async fn user_watch_state(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ServerError> {
    let (uuid, pw) = resolve_authed_uuid(&state, &headers).await?;
    let ud = state.db.get_user(&uuid, &pw).await?;
    let available: Vec<Value> = ud
        .presets
        .unwrap_or_default()
        .into_iter()
        .filter(|p| matches!(p.preset_type.as_str(), "trakt" | "anilist" | "simkl" | "mdblist" | "rpdb"))
        .map(|p| {
            json!({
                "user": "",
                "presetId": p.instance_id,
                "addon": p.preset_type,
                "viewers": false,
            })
        })
        .collect();
    Ok(ApiResponse::ok(json!({
        "push": false,
        "pull": false,
        "trackers": [],
        "available": available,
    })))
}

pub async fn user_variants_evaluate(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    use aiostreams_core::variants::{evaluate_condition, VariantEvalContext};

    let (uuid, pw) = resolve_authed_uuid(&state, &headers).await?;
    let user_data: UserData = state.db.get_user(&uuid, &pw).await?;
    let _ = user_data;

    let mut health_map = serde_json::Map::new();
    let mut health_bools = HashMap::new();
    if let Some(checks) = body.get("healthChecks").and_then(|v| v.as_array()) {
        for chk in checks {
            let cid = chk.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let url = chk.get("url").and_then(|v| v.as_str()).unwrap_or("");
            if cid.is_empty() || url.is_empty() {
                continue;
            }
            let started = Instant::now();
            let res = state.http.get(url).timeout(Duration::from_secs(5)).send().await;
            let lat = started.elapsed().as_millis() as u64;
            let now = Utc::now().timestamp_millis();
            match res {
                Ok(resp) => {
                    let ok = resp.status().is_success();
                    health_bools.insert(cid.clone(), ok);
                    health_map.insert(
                        cid,
                        json!({ "ok": ok, "status": resp.status().as_u16(), "checkedAt": now, "latencyMs": lat }),
                    );
                }
                Err(e) => {
                    health_bools.insert(cid.clone(), false);
                    health_map.insert(
                        cid,
                        json!({ "ok": false, "error": e.to_string(), "checkedAt": now, "latencyMs": lat }),
                    );
                }
            }
        }
    }

    let query_map: HashMap<String, String> = body
        .get("query")
        .and_then(|v| v.as_object())
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect()
        })
        .unwrap_or_default();
    let mut hdr_map: HashMap<String, String> = body
        .get("headers")
        .and_then(|v| v.as_object())
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect()
        })
        .unwrap_or_default();
    let ua = body
        .get("userAgent")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    hdr_map.insert("user-agent".to_string(), ua.clone());

    let ctx = VariantEvalContext {
        resource: body
            .get("resource")
            .and_then(|v| v.as_str())
            .unwrap_or("stream")
            .to_string(),
        media_type: body.get("type").and_then(|v| v.as_str()).map(str::to_string),
        id: body.get("id").and_then(|v| v.as_str()).map(str::to_string),
        user_agent: ua,
        query: query_map,
        headers: hdr_map,
        health: health_bools,
    };

    let variants = body
        .get("variants")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let outcomes: Vec<Value> = variants
        .into_iter()
        .map(|v| {
            let id = v.get("id").and_then(|x| x.as_str()).unwrap_or("variant").to_string();
            let when = v.get("when").and_then(|x| x.as_str()).unwrap_or("true").to_string();
            match evaluate_condition(&when, &ctx) {
                Ok(matched) => json!({ "id": id, "when": when, "matched": matched }),
                Err(error) => json!({ "id": id, "when": when, "matched": false, "error": error }),
            }
        })
        .collect();
    Ok(ApiResponse::ok(json!({ "variants": outcomes, "health": health_map })))
}

pub async fn user_health_checks_test(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    let _ = resolve_authed_uuid(&state, &headers).await?;
    let url = body.get("url").and_then(|v| v.as_str()).unwrap_or("");
    let started = Instant::now();
    if url.is_empty() {
        return Ok(ApiResponse::ok(json!({
            "ok": false,
            "error": "URL is required",
            "checkedAt": Utc::now().timestamp_millis(),
            "latencyMs": 0,
        })));
    }
    match state
        .http
        .get(url)
        .timeout(Duration::from_secs(8))
        .send()
        .await
    {
        Ok(resp) => Ok(ApiResponse::ok(json!({
            "ok": resp.status().is_success(),
            "status": resp.status().as_u16(),
            "checkedAt": Utc::now().timestamp_millis(),
            "latencyMs": started.elapsed().as_millis() as u64,
        }))),
        Err(e) => Ok(ApiResponse::ok(json!({
            "ok": false,
            "error": e.to_string(),
            "checkedAt": Utc::now().timestamp_millis(),
            "latencyMs": started.elapsed().as_millis() as u64,
        }))),
    }
}

// ============================================================================
// Sabnzbd / qBittorrent / Usenet / Engine / Jellyfin / Blocklist / WebDAV / Party
// ============================================================================

#[derive(Debug, Deserialize)]
struct SabQuery {
    mode: Option<String>,
    apikey: Option<String>,
}

pub fn sabnzbd_router() -> Router<AppState> {
    Router::new()
        .route("/", get(|| async { Redirect::temporary("/dashboard/engine/library") }))
        .route("/api", get(sabnzbd_api).post(sabnzbd_api))
}

async fn sabnzbd_api(Query(q): Query<SabQuery>) -> impl IntoResponse {
    let mode = q.mode.as_deref().unwrap_or("version");
    if mode == "version" {
        return (StatusCode::OK, Json(json!({ "version": "4.3.0" }))).into_response();
    }
    let check = check_auth_token(q.apikey.as_deref(), Some(Permission::Sabnzbd));
    if let aiostreams_core::auth::AuthTokenCheck::Err { reason } = check {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "status": false, "error": reason }))).into_response();
    }
    match mode {
        "queue" => (StatusCode::OK, Json(json!({ "queue": { "slots": [], "noofslots": 0, "status": "Idle" } }))).into_response(),
        "history" => (StatusCode::OK, Json(json!({ "history": { "slots": [], "noofslots": 0 } }))).into_response(),
        _ => (StatusCode::OK, Json(json!({ "status": true }))).into_response(),
    }
}

pub fn qbittorrent_router() -> Router<AppState> {
    Router::new()
        .route("/api/v2/auth/login", post(|| async { (StatusCode::OK, "Ok.") }))
        .route("/api/v2/app/version", get(|| async { (StatusCode::OK, format!("v{AIOSTREAMS_VERSION}")) }))
        .route("/api/v2/app/webapiVersion", get(|| async { (StatusCode::OK, "2.9.3") }))
        .route("/api/v2/torrents/info", get(|| async { Json(json!([])) }))
        .route("/api/v2/torrents/categories", get(|| async { Json(json!({})) }))
}

pub fn jellyfin_api_router() -> Router<AppState> {
    Router::new()
        .route("/info", get(jellyfin_info))
        .route("/quickconnect/pending", get(jellyfin_qc_pending))
        .route("/quickconnect/approve", post(jellyfin_qc_approve))
        .route("/api-keys/token", post(jellyfin_api_key))
}

async fn jellyfin_info() -> impl IntoResponse {
    ApiResponse::ok(json!({
        "enabled": GLOBAL_CONFIG.jellyfin_enabled,
        "serverUrl": GLOBAL_CONFIG.jellyfin_url.clone().unwrap_or_default(),
        "version": AIOSTREAMS_VERSION,
        "maxVersions": 0,
        "resolveOnOpen": "never",
    }))
}

async fn jellyfin_qc_pending() -> Result<Response, ServerError> {
    Err(ServerError(ApiError::with_message(
        ErrorCode::NotFound,
        "Jellyfin Quick Connect is not active on this server",
    )))
}

async fn jellyfin_qc_approve() -> impl IntoResponse {
    ApiResponse::ok(json!({ "approved": false }))
}

async fn jellyfin_api_key() -> Result<Response, ServerError> {
    Err(ServerError(ApiError::with_message(
        ErrorCode::Forbidden,
        "Jellyfin backend is disabled",
    )))
}

pub fn usenet_api_router() -> Router<AppState> {
    Router::new().route("/status", get(|| async { ApiResponse::ok(json!({ "enabled": false })) }))
}

pub fn engine_api_router() -> Router<AppState> {
    Router::new().route("/status", get(|| async { ApiResponse::ok(json!({ "running": false })) }))
}

pub fn public_blocklist_router() -> Router<AppState> {
    Router::new().route("/export", get(public_blocklist_export))
}

#[derive(Debug, Deserialize)]
pub struct PublicBlocklistExportQuery {
    format: Option<String>,
    scope: Option<String>,
    key: Option<String>,
}

async fn public_blocklist_export(
    State(state): State<AppState>,
    Query(q): Query<PublicBlocklistExportQuery>,
) -> Response {
    let settings = state
        .db
        .get_kv_json("blocklist", "settings")
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| json!({}));
    if settings.get("publicExport").and_then(|v| v.as_bool()) != Some(true) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let expected_pw = settings
        .get("publicExportPassword")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if !expected_pw.is_empty() && q.key.as_deref() != Some(expected_pw) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let format = if q.format.as_deref() == Some("warden") {
        "warden"
    } else {
        "native"
    };
    let max_scope = settings
        .get("publicExportScope")
        .and_then(|v| v.as_str())
        .unwrap_or("local");
    let scope = if max_scope == "all" && q.scope.as_deref() == Some("all") {
        "all"
    } else {
        "local"
    };
    let body = state
        .db
        .blocklist_export_ndjson(scope, format)
        .await
        .unwrap_or_default();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
        body,
    )
        .into_response()
}

pub fn seanime_router() -> Router<AppState> {
    Router::new()
        .route(
            "/extensions/{encoded_catalog_data}/stremio-custom-source.json",
            get(seanime_custom_source),
        )
        .route("/extensions/{extension_file}", get(seanime_extension))
        .route(
            "/{uuid}/{encrypted_password}/extensions/{extension_file}",
            get(seanime_user_extension),
        )
}

async fn seanime_custom_source(Path(encoded): Path<String>) -> Response {
    let Ok(bytes) = aiostreams_core::crypto::from_url_safe_base64(&encoded) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Invalid encoded catalog data" }))).into_response();
    };
    let Ok(data) = serde_json::from_slice::<Value>(&bytes) else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Invalid encoded catalog JSON" }))).into_response();
    };
    let name = data.get("name").and_then(|v| v.as_str()).unwrap_or("Stremio Custom Source");
    let id = data.get("id").and_then(|v| v.as_str()).unwrap_or("custom");
    let media_type = data.get("type").and_then(|v| v.as_str()).unwrap_or("movie");
    let manifest_url = data.get("addonManifestUrl").and_then(|v| v.as_str()).unwrap_or("");
    let logo = data.get("addonLogo").and_then(|v| v.as_str()).unwrap_or("");
    let this_url = format!("{}/seanime/extensions/{encoded}/stremio-custom-source.json", GLOBAL_CONFIG.base_url);
    Json(json!({
        "id": format!("stremio-custom-{id}"),
        "name": name,
        "version": AIOSTREAMS_VERSION,
        "manifestURI": this_url,
        "type": "custom-source",
        "language": "typescript",
        "icon": logo,
        "website": manifest_url.replace("/manifest.json", "/configure"),
        "payload": json!({
            "catalogId": id,
            "catalogType": media_type,
            "manifestUrl": manifest_url,
        }).to_string(),
    }))
    .into_response()
}

async fn seanime_extension(Path(extension_file): Path<String>) -> Response {
    let ext_id = extension_file.trim_end_matches(".json");
    if ext_id.is_empty() || ext_id.contains("..") {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "Extension not found" }))).into_response();
    }
    Json(json!({
        "id": ext_id,
        "name": format!("AIOStreams ({ext_id})"),
        "version": AIOSTREAMS_VERSION,
        "manifestURI": format!("{}/seanime/extensions/{ext_id}.json", GLOBAL_CONFIG.base_url),
        "website": format!("{}/stremio/configure", GLOBAL_CONFIG.base_url),
    }))
    .into_response()
}

async fn seanime_user_extension(
    State(state): State<AppState>,
    Path((uuid, encrypted_password, extension_file)): Path<(String, String, String)>,
) -> Response {
    let ext_id = extension_file.trim_end_matches(".json");
    if ext_id.is_empty() || ext_id.contains("..") {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "Extension not found" }))).into_response();
    }
    let resolved_uuid = match state.db.resolve_alias(&uuid).await {
        Ok(Some((u, _))) => u,
        _ => uuid.clone(),
    };
    if !state.db.check_user_exists(&resolved_uuid).await.unwrap_or(false)
        || decrypt_string(&encrypted_password, None).is_err()
    {
        return ServerError(ApiError::new(ErrorCode::UserInvalidDetails)).into_response();
    }
    Json(json!({
        "id": ext_id,
        "name": format!("AIOStreams ({ext_id})"),
        "version": AIOSTREAMS_VERSION,
        "manifestURI": format!("{}/seanime/{resolved_uuid}/{encrypted_password}/extensions/{ext_id}.json", GLOBAL_CONFIG.base_url),
        "stremioManifestUrl": format!("{}/stremio/{resolved_uuid}/{encrypted_password}/manifest.json", GLOBAL_CONFIG.base_url),
        "website": format!("{}/stremio/{resolved_uuid}/{encrypted_password}/configure", GLOBAL_CONFIG.base_url),
    }))
    .into_response()
}

pub fn webdav_router() -> Router<AppState> {
    Router::new().fallback(|| async {
        (
            StatusCode::NOT_IMPLEMENTED,
            "WebDAV virtual filesystem is not enabled in this container",
        )
    })
}

pub fn party_router() -> Router<AppState> {
    Router::new()
        .route("/status", get(|| async { ApiResponse::ok(json!({ "enabled": true, "rooms": 0 })) }))
        .route("/v1", get(|| async { Json(json!({ "v": 1, "relay": "disabled" })) }))
        .route(
            "/v1/parties",
            get(|| async {
                (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "error": "Sign in to this server first" })),
                )
            }),
        )
}
