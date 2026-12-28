use chrono::Utc;
use hmac::{Hmac, Mac};
use once_cell::sync::Lazy;
use rand::RngCore;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::config::GLOBAL_CONFIG;
use crate::crypto::{from_url_safe_base64, to_url_safe_base64};
use crate::error::{ApiError, ErrorCode};
use crate::models::UserData;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Permission {
    #[serde(rename = "admin")]
    Admin,
    #[serde(rename = "proxy")]
    Proxy,
    #[serde(rename = "service")]
    Service,
    #[serde(rename = "sabnzbd")]
    Sabnzbd,
    #[serde(rename = "qbittorrent")]
    Qbittorrent,
    #[serde(rename = "webdav")]
    Webdav,
    #[serde(rename = "createConfig")]
    CreateConfig,
}

impl Permission {
    pub const ALL: &'static [Permission] = &[
        Permission::Admin,
        Permission::Proxy,
        Permission::Service,
        Permission::Sabnzbd,
        Permission::Qbittorrent,
        Permission::Webdav,
        Permission::CreateConfig,
    ];

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "admin" => Some(Self::Admin),
            "proxy" => Some(Self::Proxy),
            "service" => Some(Self::Service),
            "sabnzbd" => Some(Self::Sabnzbd),
            "qbittorrent" => Some(Self::Qbittorrent),
            "webdav" => Some(Self::Webdav),
            "createConfig" => Some(Self::CreateConfig),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Proxy => "proxy",
            Self::Service => "service",
            Self::Sabnzbd => "sabnzbd",
            Self::Qbittorrent => "qbittorrent",
            Self::Webdav => "webdav",
            Self::CreateConfig => "createConfig",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionSource {
    Password,
    Oidc,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUser {
    pub username: String,
    pub is_admin: bool,
    pub permissions: Vec<Permission>,
    pub source: SessionSource,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SessionPayload {
    u: String,
    a: bool,
    exp: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    p: Option<Vec<Permission>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    s: Option<String>,
}

pub fn constant_time_equals(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn parse_credential(raw: Option<&str>) -> Option<(String, String)> {
    let raw = raw.filter(|s| !s.is_empty())?;
    let decoded = if raw.contains(':') {
        raw.to_string()
    } else {
        let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, raw)
            .or_else(|_| from_url_safe_base64(raw))
            .ok()?;
        String::from_utf8(bytes).ok()?
    };
    let (user, pass) = decoded.split_once(':')?;
    if user.is_empty() || pass.is_empty() {
        return None;
    }
    Some((user.to_string(), pass.to_string()))
}

pub fn validate_credentials(username: &str, password: &str) -> bool {
    let Some(stored) = GLOBAL_CONFIG.auth_users.get(username) else {
        return false;
    };
    constant_time_equals(stored, password)
}

pub enum AuthTokenCheck {
    Ok { username: String, password: String },
    Err { reason: String },
}

pub fn check_auth_token(raw: Option<&str>, permission: Option<Permission>) -> AuthTokenCheck {
    let Some((username, password)) = parse_credential(raw) else {
        return AuthTokenCheck::Err {
            reason: "credential is not a user:pass or base64(user:pass) pair".to_string(),
        };
    };
    if !GLOBAL_CONFIG.auth_users.contains_key(&username) {
        return AuthTokenCheck::Err {
            reason: format!("user \"{username}\" not found in AIOSTREAMS_AUTH"),
        };
    }
    if !validate_credentials(&username, &password) {
        return AuthTokenCheck::Err {
            reason: format!("wrong password for user \"{username}\""),
        };
    }
    if let Some(perm) = permission {
        if !has_permission(&username, perm) {
            return AuthTokenCheck::Err {
                reason: format!("user \"{username}\" lacks the \"{}\" permission", perm.as_str()),
            };
        }
    }
    AuthTokenCheck::Ok { username, password }
}

pub fn get_effective_permissions(username: &str) -> Vec<Permission> {
    if let Some(configured) = GLOBAL_CONFIG.auth_permissions.get(username) {
        let mut perms: Vec<Permission> = configured
            .iter()
            .filter_map(|p| Permission::parse(p))
            .collect();
        if perms.contains(&Permission::Admin) {
            return Permission::ALL.to_vec();
        }
        perms.sort_by_key(|p| p.as_str());
        perms.dedup();
        return perms;
    }

    let is_admin = GLOBAL_CONFIG.auth_admins.is_empty()
        || GLOBAL_CONFIG.auth_admins.iter().any(|u| u == username);
    if is_admin {
        return Permission::ALL.to_vec();
    }

    let can_proxy = GLOBAL_CONFIG.auth_proxy.is_empty()
        || GLOBAL_CONFIG.auth_proxy.iter().any(|u| u == username);
    let mut perms = vec![
        Permission::Service,
        Permission::Sabnzbd,
        Permission::Qbittorrent,
        Permission::Webdav,
        Permission::CreateConfig,
    ];
    if can_proxy {
        perms.push(Permission::Proxy);
    }
    perms
}

pub fn has_permission(username: &str, permission: Permission) -> bool {
    let perms = get_effective_permissions(username);
    perms.contains(&Permission::Admin) || perms.contains(&permission)
}

pub fn is_admin_user(username: &str) -> bool {
    has_permission(username, Permission::Admin)
}

fn sign_data(data: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(&GLOBAL_CONFIG.secret_key)
        .expect("HMAC accepts any 32-byte key");
    mac.update(data.as_bytes());
    to_url_safe_base64(&mac.finalize().into_bytes())
}

pub fn encode_signed_payload<T: Serialize>(payload: &T) -> Option<String> {
    let json = serde_json::to_vec(payload).ok()?;
    let body = to_url_safe_base64(&json);
    let sig = sign_data(&body);
    Some(format!("{body}.{sig}"))
}

pub fn decode_signed_payload<T: DeserializeOwned>(token: Option<&str>) -> Option<T> {
    let token = token?;
    let (body, sig) = token.rsplit_once('.')?;
    if body.is_empty() || !constant_time_equals(sig, &sign_data(body)) {
        return None;
    }
    let bytes = from_url_safe_base64(body).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub fn issue_session(
    username: &str,
    permissions: Option<Vec<Permission>>,
    source: SessionSource,
) -> Option<String> {
    let ttl = GLOBAL_CONFIG.session_ttl_seconds as i64;
    let is_oidc = source == SessionSource::Oidc;
    let perms = permissions.unwrap_or_default();
    let payload = SessionPayload {
        u: username.to_string(),
        a: if is_oidc {
            perms.contains(&Permission::Admin)
        } else {
            is_admin_user(username)
        },
        exp: Utc::now().timestamp() + ttl,
        p: if is_oidc { Some(perms) } else { None },
        s: if is_oidc {
            Some("oidc".to_string())
        } else {
            None
        },
    };
    encode_signed_payload(&payload)
}

pub fn verify_session(token: Option<&str>) -> Option<SessionUser> {
    let payload: SessionPayload = decode_signed_payload(token)?;
    if payload.exp < Utc::now().timestamp() {
        return None;
    }
    if payload.s.as_deref() == Some("oidc") {
        let perms = payload.p?;
        let expanded = if perms.contains(&Permission::Admin) {
            Permission::ALL.to_vec()
        } else {
            perms
        };
        return Some(SessionUser {
            username: payload.u,
            is_admin: expanded.contains(&Permission::Admin),
            permissions: expanded,
            source: SessionSource::Oidc,
        });
    }

    let perms = get_effective_permissions(&payload.u);
    Some(SessionUser {
        username: payload.u,
        is_admin: perms.contains(&Permission::Admin),
        permissions: perms,
        source: SessionSource::Password,
    })
}

pub fn session_has_permission(user: &SessionUser, permission: Permission) -> bool {
    user.permissions.contains(&Permission::Admin) || user.permissions.contains(&permission)
}

pub fn get_config_access_key() -> Option<&'static str> {
    if !GLOBAL_CONFIG.auth_required {
        return None;
    }
    GLOBAL_CONFIG
        .config_access_key
        .as_deref()
        .filter(|k| !k.is_empty())
}

pub fn assert_config_access_key(config: &UserData) -> Result<(), ApiError> {
    let Some(expected) = get_config_access_key() else {
        return Ok(());
    };
    let provided = config.access_key.as_deref().unwrap_or("");
    if provided.is_empty() || !constant_time_equals(provided, expected) {
        return Err(ApiError::new(ErrorCode::AddonPasswordInvalid));
    }
    Ok(())
}

// ============================================================================
// OIDC PKCE Authorization & Discovery
// ============================================================================

#[derive(Debug, Clone, Deserialize)]
pub struct OidcProviderMetadata {
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    #[serde(default)]
    pub userinfo_endpoint: Option<String>,
}

#[derive(Debug, Clone)]
pub struct OidcAuthorisationRequest {
    pub url: String,
    pub state: String,
    pub nonce: String,
    pub code_verifier: String,
}

#[derive(Debug, Clone)]
pub struct OidcIdentity {
    pub username: String,
    pub groups: Vec<String>,
}

#[derive(Debug, Clone)]
pub enum OidcLoginError {
    DiscoveryFailed(String),
    ClaimsInvalid(String),
    ExchangeFailed(String),
}

static OIDC_DISCOVERY_CACHE: Lazy<Mutex<Option<(String, OidcProviderMetadata, Instant)>>> =
    Lazy::new(|| Mutex::new(None));

pub fn is_oidc_available() -> bool {
    let o = &GLOBAL_CONFIG.oidc;
    o.enabled && o.issuer.is_some() && o.client_id.is_some()
}

pub fn effective_redirect_uri() -> String {
    format!("{}/api/v1/auth/oidc/callback", GLOBAL_CONFIG.base_url)
}

pub fn parse_permission_spec(spec: &str) -> Option<Vec<Permission>> {
    let trimmed = spec.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
        return Some(Vec::new());
    }
    let mut set = HashSet::new();
    for part in trimmed.split('|') {
        let p = Permission::parse(part)?;
        set.insert(p);
    }
    if set.contains(&Permission::Admin) {
        return Some(Permission::ALL.to_vec());
    }
    let mut out: Vec<Permission> = set.into_iter().collect();
    out.sort_by_key(|p| p.as_str());
    Some(out)
}

pub fn resolve_oidc_permissions(
    groups: &[String],
    group_permissions: &HashMap<String, String>,
    default_spec: &str,
) -> Option<Vec<Permission>> {
    let mut granted = HashSet::new();
    let mut matched = false;

    for group in groups {
        if let Some(spec) = group_permissions.get(group) {
            matched = true;
            let parsed = parse_permission_spec(spec)?;
            granted.extend(parsed);
        }
    }

    if !matched {
        if default_spec.trim().is_empty() {
            return None;
        }
        let parsed = parse_permission_spec(default_spec)?;
        granted.extend(parsed);
    }

    if granted.contains(&Permission::Admin) {
        return Some(Permission::ALL.to_vec());
    }
    let mut out: Vec<Permission> = granted.into_iter().collect();
    out.sort_by_key(|p| p.as_str());
    Some(out)
}

pub fn sanitise_next_path(raw: Option<&str>, fallback: &str) -> String {
    let Some(raw) = raw.filter(|s| !s.is_empty()) else {
        return fallback.to_string();
    };
    let decoded = urlencoding::decode(raw)
        .map(|s| s.into_owned())
        .unwrap_or_else(|_| raw.to_string());
    if !decoded.starts_with('/')
        || decoded.starts_with("//")
        || decoded.starts_with("/\\")
        || decoded.chars().any(|c| c.is_control())
        || decoded.len() > 512
    {
        return fallback.to_string();
    }
    decoded
}

pub fn sanitise_oidc_username(raw: Option<&Value>, prefix: &str) -> Option<String> {
    let raw_str = raw.and_then(|v| v.as_str())?;
    let trimmed = raw_str.trim();
    if trimmed.is_empty() || trimmed.len() > 128 || trimmed.chars().any(|c| c.is_control()) {
        return None;
    }
    Some(format!("{prefix}{trimmed}"))
}

pub fn normalise_groups(raw: Option<&Value>) -> Vec<String> {
    match raw {
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(str::trim))
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect(),
        Some(Value::String(s)) => s
            .split([',', ' '])
            .map(str::trim)
            .filter(|x| !x.is_empty())
            .map(String::from)
            .collect(),
        _ => Vec::new(),
    }
}

async fn get_oidc_provider_metadata(
    http: &reqwest::Client,
) -> Result<OidcProviderMetadata, OidcLoginError> {
    let issuer = GLOBAL_CONFIG
        .oidc
        .issuer
        .as_deref()
        .ok_or_else(|| OidcLoginError::DiscoveryFailed("OIDC issuer is unset".to_string()))?;
    if !GLOBAL_CONFIG.oidc.allow_insecure_requests && !issuer.starts_with("https://") {
        return Err(OidcLoginError::DiscoveryFailed(
            "OIDC issuer must use HTTPS unless AIOSTREAMS_OIDC_ALLOW_INSECURE_REQUESTS=true"
                .to_string(),
        ));
    }

    if let Ok(guard) = OIDC_DISCOVERY_CACHE.lock() {
        if let Some((cached_issuer, meta, cached_at)) = guard.as_ref() {
            if cached_issuer == issuer && cached_at.elapsed() < Duration::from_secs(300) {
                return Ok(meta.clone());
            }
        }
    }

    let url = format!("{}/.well-known/openid-configuration", issuer.trim_end_matches('/'));
    let resp = http
        .get(&url)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| OidcLoginError::DiscoveryFailed(e.to_string()))?;
    if !resp.status().is_success() {
        return Err(OidcLoginError::DiscoveryFailed(format!(
            "HTTP {}",
            resp.status()
        )));
    }
    let meta: OidcProviderMetadata = resp
        .json()
        .await
        .map_err(|e| OidcLoginError::DiscoveryFailed(e.to_string()))?;

    if let Ok(mut guard) = OIDC_DISCOVERY_CACHE.lock() {
        *guard = Some((issuer.to_string(), meta.clone(), Instant::now()));
    }
    Ok(meta)
}

fn random_url_token(bytes_len: usize) -> String {
    let mut bytes = vec![0u8; bytes_len];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    to_url_safe_base64(&bytes)
}

pub async fn build_oidc_authorisation_request(
    http: &reqwest::Client,
) -> Result<OidcAuthorisationRequest, OidcLoginError> {
    let meta = get_oidc_provider_metadata(http).await?;
    let client_id = GLOBAL_CONFIG
        .oidc
        .client_id
        .as_deref()
        .ok_or_else(|| OidcLoginError::DiscoveryFailed("Missing client_id".to_string()))?;

    let state = random_url_token(24);
    let nonce = random_url_token(24);
    let code_verifier = random_url_token(32);

    let challenge_hash = Sha256::digest(code_verifier.as_bytes());
    let code_challenge = to_url_safe_base64(&challenge_hash);

    let mut auth_url = reqwest::Url::parse(&meta.authorization_endpoint)
        .map_err(|e| OidcLoginError::DiscoveryFailed(e.to_string()))?;
    auth_url
        .query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", client_id)
        .append_pair("redirect_uri", &effective_redirect_uri())
        .append_pair("scope", &GLOBAL_CONFIG.oidc.scopes.join(" "))
        .append_pair("state", &state)
        .append_pair("nonce", &nonce)
        .append_pair("code_challenge", &code_challenge)
        .append_pair("code_challenge_method", "S256");

    Ok(OidcAuthorisationRequest {
        url: auth_url.to_string(),
        state,
        nonce,
        code_verifier,
    })
}

pub async fn complete_oidc_login(
    http: &reqwest::Client,
    code: &str,
    code_verifier: &str,
    expected_nonce: &str,
) -> Result<OidcIdentity, OidcLoginError> {
    let meta = get_oidc_provider_metadata(http).await?;
    let client_id = GLOBAL_CONFIG
        .oidc
        .client_id
        .as_deref()
        .ok_or_else(|| OidcLoginError::ExchangeFailed("Missing client_id".to_string()))?;

    let mut params_map: HashMap<&str, String> = HashMap::new();
    params_map.insert("grant_type", "authorization_code".to_string());
    params_map.insert("code", code.to_string());
    params_map.insert("redirect_uri", effective_redirect_uri());
    params_map.insert("client_id", client_id.to_string());
    params_map.insert("code_verifier", code_verifier.to_string());
    if let Some(ref secret) = GLOBAL_CONFIG.oidc.client_secret {
        params_map.insert("client_secret", secret.clone());
    }

    let resp = http
        .post(&meta.token_endpoint)
        .form(&params_map)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| OidcLoginError::ExchangeFailed(e.to_string()))?;
    if !resp.status().is_success() {
        return Err(OidcLoginError::ExchangeFailed(format!(
            "Token endpoint returned HTTP {}",
            resp.status()
        )));
    }
    let token_json: Value = resp
        .json()
        .await
        .map_err(|e| OidcLoginError::ExchangeFailed(e.to_string()))?;

    let id_token = token_json
        .get("id_token")
        .and_then(|v| v.as_str())
        .ok_or_else(|| OidcLoginError::ExchangeFailed("Missing id_token in response".to_string()))?;

    let jwt_parts: Vec<&str> = id_token.split('.').collect();
    if jwt_parts.len() < 2 {
        return Err(OidcLoginError::ClaimsInvalid("Malformed JWT id_token".to_string()));
    }
    let claim_bytes = from_url_safe_base64(jwt_parts[1])
        .map_err(|_| OidcLoginError::ClaimsInvalid("Invalid base64 in id_token".to_string()))?;
    let mut claims: serde_json::Map<String, Value> = serde_json::from_slice(&claim_bytes)
        .map_err(|e| OidcLoginError::ClaimsInvalid(e.to_string()))?;

    if let Some(nonce) = claims.get("nonce").and_then(|v| v.as_str()) {
        if !constant_time_equals(nonce, expected_nonce) {
            return Err(OidcLoginError::ClaimsInvalid("Nonce mismatch".to_string()));
        }
    }

    let username_claim = &GLOBAL_CONFIG.oidc.username_claim;
    let groups_claim = &GLOBAL_CONFIG.oidc.groups_claim;

    if (!claims.contains_key(username_claim) || !claims.contains_key(groups_claim))
        && meta.userinfo_endpoint.is_some()
    {
        if let (Some(endpoint), Some(access_token)) = (
            meta.userinfo_endpoint.as_deref(),
            token_json.get("access_token").and_then(|v| v.as_str()),
        ) {
            if let Ok(ui_resp) = http
                .get(endpoint)
                .bearer_auth(access_token)
                .timeout(Duration::from_secs(10))
                .send()
                .await
            {
                if let Ok(Value::Object(extra)) = ui_resp.json::<Value>().await {
                    for (k, v) in extra {
                        claims.insert(k, v);
                    }
                }
            }
        }
    }

    let username = sanitise_oidc_username(
        claims.get(username_claim),
        &GLOBAL_CONFIG.oidc.username_prefix,
    )
    .ok_or_else(|| {
        OidcLoginError::ClaimsInvalid(format!(
            "Provider did not return usable '{username_claim}' claim"
        ))
    })?;

    Ok(OidcIdentity {
        username,
        groups: normalise_groups(claims.get(groups_claim)),
    })
}
