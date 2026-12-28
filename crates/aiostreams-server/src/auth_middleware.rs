use axum::http::{header, HeaderMap, HeaderValue};
use axum::response::{IntoResponse, Redirect, Response};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use chrono::Utc;
use serde::{Deserialize, Serialize};

use aiostreams_core::auth::{
    decode_signed_payload, encode_signed_payload, get_config_access_key, issue_session,
    session_has_permission, verify_session, Permission, SessionSource, SessionUser,
};
use aiostreams_core::crypto::is_encrypted;
use aiostreams_core::{ApiError, ErrorCode, UserData, GLOBAL_CONFIG};

use crate::state::{AppState, ServerError};

pub const SESSION_COOKIE: &str = "aiostreams.session";
pub const CONFIG_SESSION_COOKIE: &str = "aiostreams.config-session";
pub const CONFIG_SESSION_MARKER_COOKIE: &str = "aiostreams.has-config-session";
pub const CONFIG_SESSION_PATH: &str = "/api";
pub const CONFIG_SESSION_MARKER_PATH: &str = "/";

pub const OIDC_STATE_COOKIE: &str = "aiostreams.oidc";
pub const OIDC_COOKIE_PATH: &str = "/api/v1/auth/oidc";
pub const OIDC_STATE_TTL_SECONDS: i64 = 600;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcStateBlob {
    pub st: String,
    pub n: String,
    pub v: String,
    pub nx: String,
    pub exp: i64,
}

pub fn read_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let Some((k, v)) = part.split_once('=') else {
            continue;
        };
        if k.trim() == name {
            let trimmed = v.trim();
            return Some(
                urlencoding::decode(trimmed)
                    .map(|s| s.into_owned())
                    .unwrap_or_else(|_| trimmed.to_string()),
            );
        }
    }
    None
}

pub fn is_secure_request(headers: &HeaderMap) -> bool {
    let forwarded_proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.eq_ignore_ascii_case("https"))
        .unwrap_or(false);
    let forwarded_ssl = headers
        .get("x-forwarded-ssl")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.eq_ignore_ascii_case("on"))
        .unwrap_or(false);
    forwarded_proto || forwarded_ssl
}

fn format_cookie(
    name: &str,
    value: &str,
    path: &str,
    http_only: bool,
    secure: bool,
    same_site: &str,
    max_age_secs: Option<i64>,
) -> String {
    let mut s = format!(
        "{name}={}; Path={path}; SameSite={same_site}",
        urlencoding::encode(value)
    );
    if http_only {
        s.push_str("; HttpOnly");
    }
    if secure {
        s.push_str("; Secure");
    }
    if let Some(secs) = max_age_secs {
        s.push_str(&format!("; Max-Age={}", secs.max(0)));
    }
    s
}

fn append_cookie(resp_headers: &mut HeaderMap, cookie_str: &str) {
    if let Ok(hv) = HeaderValue::from_str(cookie_str) {
        resp_headers.append(header::SET_COOKIE, hv);
    }
}

pub fn set_session_cookie(
    req_headers: &HeaderMap,
    resp_headers: &mut HeaderMap,
    username: &str,
    permissions: Option<Vec<Permission>>,
    source: SessionSource,
) {
    let Some(token) = issue_session(username, permissions, source) else {
        return;
    };
    let cookie = format_cookie(
        SESSION_COOKIE,
        &token,
        "/",
        true,
        is_secure_request(req_headers),
        "Strict",
        Some(GLOBAL_CONFIG.session_ttl_seconds as i64),
    );
    append_cookie(resp_headers, &cookie);
}

pub fn clear_session_cookie(resp_headers: &mut HeaderMap) {
    let cookie = format_cookie(SESSION_COOKIE, "", "/", true, false, "Strict", Some(0));
    append_cookie(resp_headers, &cookie);
}

pub fn set_config_session_cookie(
    req_headers: &HeaderMap,
    resp_headers: &mut HeaderMap,
    token: &str,
    remembered: bool,
    expires_at_ms: i64,
) {
    let secure = is_secure_request(req_headers);
    let max_age = if remembered {
        Some(((expires_at_ms - Utc::now().timestamp_millis()) / 1000).max(0))
    } else {
        None
    };
    let c1 = format_cookie(
        CONFIG_SESSION_COOKIE,
        token,
        CONFIG_SESSION_PATH,
        true,
        secure,
        "Strict",
        max_age,
    );
    let c2 = format_cookie(
        CONFIG_SESSION_MARKER_COOKIE,
        "1",
        CONFIG_SESSION_MARKER_PATH,
        false,
        secure,
        "Strict",
        max_age,
    );
    append_cookie(resp_headers, &c1);
    append_cookie(resp_headers, &c2);
}

pub fn clear_config_session_cookie(resp_headers: &mut HeaderMap) {
    let c1 = format_cookie(
        CONFIG_SESSION_COOKIE,
        "",
        CONFIG_SESSION_PATH,
        true,
        false,
        "Strict",
        Some(0),
    );
    let c2 = format_cookie(
        CONFIG_SESSION_MARKER_COOKIE,
        "",
        CONFIG_SESSION_MARKER_PATH,
        false,
        false,
        "Strict",
        Some(0),
    );
    append_cookie(resp_headers, &c1);
    append_cookie(resp_headers, &c2);
}

pub fn set_oidc_state_cookie(
    req_headers: &HeaderMap,
    resp_headers: &mut HeaderMap,
    state: &str,
    nonce: &str,
    verifier: &str,
    next: &str,
) {
    let blob = OidcStateBlob {
        st: state.to_string(),
        n: nonce.to_string(),
        v: verifier.to_string(),
        nx: next.to_string(),
        exp: Utc::now().timestamp() + OIDC_STATE_TTL_SECONDS,
    };
    if let Some(encoded) = encode_signed_payload(&blob) {
        let cookie = format_cookie(
            OIDC_STATE_COOKIE,
            &encoded,
            OIDC_COOKIE_PATH,
            true,
            is_secure_request(req_headers),
            "Lax",
            Some(OIDC_STATE_TTL_SECONDS),
        );
        append_cookie(resp_headers, &cookie);
    }
}

pub fn read_oidc_state_cookie(headers: &HeaderMap) -> Option<OidcStateBlob> {
    let raw = read_cookie(headers, OIDC_STATE_COOKIE)?;
    let blob: OidcStateBlob = decode_signed_payload(Some(&raw))?;
    if blob.exp < Utc::now().timestamp() {
        return None;
    }
    Some(blob)
}

pub fn clear_oidc_state_cookie(resp_headers: &mut HeaderMap) {
    let cookie = format_cookie(
        OIDC_STATE_COOKIE,
        "",
        OIDC_COOKIE_PATH,
        true,
        false,
        "Lax",
        Some(0),
    );
    append_cookie(resp_headers, &cookie);
}

pub fn attach_session(headers: &HeaderMap) -> Option<SessionUser> {
    let cookie = read_cookie(headers, SESSION_COOKIE)?;
    verify_session(Some(&cookie))
}

pub fn inject_access_key(session: Option<&SessionUser>, config: &mut UserData) {
    if session.is_some() {
        if let Some(key) = get_config_access_key() {
            config.access_key = Some(key.to_string());
        }
    }
}

fn accepts_html(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.contains("text/html"))
        .unwrap_or(false)
}

pub fn require_session_or_redirect(
    headers: &HeaderMap,
    original_uri: &str,
) -> Result<SessionUser, Response> {
    if let Some(user) = attach_session(headers) {
        return Ok(user);
    }
    if accepts_html(headers) {
        let next = urlencoding::encode(original_uri);
        return Err(Redirect::temporary(&format!("/login?next={next}")).into_response());
    }
    Err(ServerError(ApiError::new(ErrorCode::Unauthorized)).into_response())
}

pub fn require_session_if_auth_required(
    headers: &HeaderMap,
    original_uri: &str,
) -> Result<Option<SessionUser>, Response> {
    if !GLOBAL_CONFIG.auth_required {
        return Ok(attach_session(headers));
    }
    require_session_or_redirect(headers, original_uri).map(Some)
}

pub fn require_permission_api(
    headers: &HeaderMap,
    perm: Permission,
) -> Result<SessionUser, ServerError> {
    let user = attach_session(headers)
        .ok_or_else(|| ServerError(ApiError::new(ErrorCode::Unauthorized)))?;
    if !session_has_permission(&user, perm) {
        return Err(ServerError(ApiError::new(ErrorCode::Forbidden)));
    }
    Ok(user)
}

pub fn parse_basic_auth(headers: &HeaderMap) -> Option<(String, String)> {
    let raw = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let b64 = raw.strip_prefix("Basic ")?;
    let decoded = STANDARD.decode(b64.trim()).ok()?;
    let text = String::from_utf8(decoded).ok()?;
    let (u, p) = text.split_once(':')?;
    Some((u.to_string(), p.to_string()))
}

pub async fn resolve_config_credentials(
    state: &AppState,
    headers: &HeaderMap,
    allow_encrypted: bool,
) -> Result<Option<(String, String)>, ApiError> {
    if let Some((u, p)) = parse_basic_auth(headers) {
        if !allow_encrypted && is_encrypted(&p) {
            return Err(ApiError::with_message(
                ErrorCode::BadRequest,
                "Encrypted passwords are not accepted on this endpoint",
            ));
        }
        return Ok(Some((u, p)));
    }

    if !GLOBAL_CONFIG.config_sessions_enabled {
        return Ok(None);
    }

    if let Some(tok) = read_cookie(headers, CONFIG_SESSION_COOKIE) {
        if let Some((uuid, plain_pw)) = state
            .db
            .resolve_config_session(&tok, GLOBAL_CONFIG.config_session_ttl_seconds)
            .await?
        {
            return Ok(Some((uuid, plain_pw)));
        }
    }

    Ok(None)
}
