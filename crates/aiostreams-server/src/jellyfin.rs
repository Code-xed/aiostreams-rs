use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{OriginalUri, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use urlencoding::{decode as url_decode, encode as url_encode};

use aiostreams_core::constants::AIOSTREAMS_VERSION;
use aiostreams_core::crypto::{
    encrypt_string, from_url_safe_base64, generate_uuid, get_simple_text_hash, hmac_sha256_hex,
    to_url_safe_base64, IdParser, IdType,
};
use aiostreams_core::metadata::MetadataService;
use aiostreams_core::models::{ManifestCatalog, Meta, MetaPreview, MetaVideo, ParsedStream};
use aiostreams_core::sync_group::{
    GroupEvent, GroupRequest, QueueItemInput, RepeatMode, ShuffleMode, SyncGroup,
};
use aiostreams_core::watch_state::{
    dispatch_rating, dispatch_scrobble, dispatch_watched, tracker_sinks_for_user, ScrobbleAction,
    ScrobbleMedia,
};
use aiostreams_core::{
    AioStreams, AioStreamsOptions, ApiError, ErrorCode, UserData, GLOBAL_CONFIG,
};

use crate::auth_middleware::{parse_basic_auth, resolve_config_credentials};
use crate::state::{ApiResponse, AppState, ServerError};

const PRODUCT_NAME: &str = "AIOStreams";
const TICKS_PER_MS: i64 = 10_000;
const KEEPALIVE_SECONDS: i64 = 30;
const QUICK_CONNECT_TTL_SECS: i64 = 600;
const MAX_SYNCPLAY_GROUPS: usize = 64;

fn env_str(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().trim_matches('"').trim_matches('\'').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_usize_default(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .unwrap_or(default)
}

fn env_u64_default(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

fn jf_version() -> String {
    env_str("JELLYFIN_VERSION", "12.0.0")
}

fn jf_max_versions() -> usize {
    env_usize_default("JELLYFIN_MAX_VERSIONS", 50).min(500)
}

fn jf_resolve_on_open() -> String {
    env_str("JELLYFIN_RESOLVE_ON_OPEN", "user")
}

fn jf_max_catalog_items() -> usize {
    let v = env_usize_default("JELLYFIN_MAX_CATALOG_ITEMS", 250);
    if v == 0 {
        500
    } else {
        v
    }
}

fn jf_max_libraries() -> usize {
    let v = env_usize_default("JELLYFIN_MAX_LIBRARIES", 500);
    if v == 0 {
        500
    } else {
        v.min(500)
    }
}

fn jf_stream_cache_ttl() -> i64 {
    env_u64_default("JELLYFIN_STREAM_CACHE_TTL", 180) as i64
}

fn jf_image_delivery() -> String {
    env_str("JELLYFIN_IMAGE_DELIVERY", "redirect")
}

fn jf_segments_enabled() -> bool {
    std::env::var("JELLYFIN_SEGMENTS_ENABLED")
        .ok()
        .map(|v| !matches!(v.trim().to_ascii_lowercase().as_str(), "0" | "false" | "no"))
        .unwrap_or(true)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct QuickConnectEntry {
    secret: String,
    code: String,
    device_id: String,
    device_name: String,
    app_name: String,
    app_version: String,
    date_added: String,
    created_at: i64,
    uuid: Option<String>,
    encrypted_password: Option<String>,
    profile: Option<String>,
}

#[derive(Debug, Clone)]
struct SessionEntry {
    id: String,
    user_id: String,
    user_name: String,
    scope_key: String,
    device_id: String,
    device_name: String,
    client_name: String,
    client_version: String,
    now_playing_id: Option<String>,
    position_ticks: i64,
    is_paused: bool,
    last_activity: String,
}

#[derive(Debug, Clone)]
struct SyncPlayGroupEntry {
    id: String,
    name: String,
    scope_key: String,
    group: SyncGroup,
}

#[derive(Debug, Clone)]
struct StreamMemo {
    streams: Vec<ParsedStream>,
    runtime_ms: f64,
    created_at: i64,
}

#[derive(Debug, Clone, Default)]
struct CachedDescriptor {
    item_id: String,
    stremio_id: String,
    media_type: String,
    name: String,
    overview: Option<String>,
    year: Option<i64>,
    rating: Option<f64>,
    genres: Vec<String>,
    runtime_ms: Option<f64>,
    poster: Option<String>,
    backdrop: Option<String>,
    logo: Option<String>,
    series_id: Option<String>,
    series_name: Option<String>,
    season_number: Option<i64>,
    episode_number: Option<i64>,
    parent_id: Option<String>,
    is_live: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WatchEntry {
    played: bool,
    play_count: i64,
    playback_position_ticks: i64,
    is_favorite: bool,
    rating: Option<f64>,
    last_played_date: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlaylistRecord {
    id: String,
    name: String,
    media_type: String,
    items: Vec<String>,
    created_at: String,
}

type ScopeSocketList = Vec<(String, mpsc::UnboundedSender<String>)>;

#[derive(Default)]
struct JellyfinStore {
    quick_connect: Mutex<HashMap<String, QuickConnectEntry>>,
    sessions: Mutex<HashMap<String, SessionEntry>>,
    sync_groups: Mutex<HashMap<String, SyncPlayGroupEntry>>,
    stream_memos: Mutex<HashMap<String, StreamMemo>>,
    items: Mutex<HashMap<String, CachedDescriptor>>,
    segments_cache: Mutex<HashMap<String, (i64, Vec<Value>)>>,
    scope_sockets: Mutex<HashMap<String, ScopeSocketList>>,
    client_sockets: Mutex<HashMap<String, Vec<mpsc::UnboundedSender<String>>>>,
}

static STORE: OnceLock<JellyfinStore> = OnceLock::new();

fn store() -> &'static JellyfinStore {
    STORE.get_or_init(JellyfinStore::default)
}

#[derive(Debug, Clone, Default)]
struct JfClientInfo {
    name: String,
    device: String,
    device_id: String,
    version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TokenPayload {
    u: String,
    p: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prof: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    a: Option<String>,
    #[serde(default)]
    c: String,
    #[serde(default)]
    d: String,
    #[serde(default)]
    dn: String,
    #[serde(default)]
    v: String,
    iat: i64,
}

#[derive(Debug, Clone)]
struct JfProfile {
    id: String,
    name: String,
    lock: Option<String>,
    avatar: Option<String>,
    variant: Option<String>,
}

#[derive(Debug, Clone)]
struct JfContext {
    uuid: String,
    encrypted_password: String,
    user_data: UserData,
    profile: JfProfile,
    is_api_key: bool,
    client: JfClientInfo,
    user_id: String,
    scope_key: String,
    mount_prefix: String,
}

impl JfContext {
    fn base_url(&self, headers: &HeaderMap) -> String {
        format!("{}{}", request_origin(headers), self.mount_prefix)
    }

    fn effective_user_data(&self) -> UserData {
        // Check if profile selects a variant; clone user_data seamlessly
        let mut ud = self.user_data.clone();
        if let Some(ref variant) = self.profile.variant {
            ud.extra
                .insert("activeVariant".to_string(), Value::String(variant.clone()));
        }
        ud
    }
}

fn server_id(scope: &str) -> String {
    get_simple_text_hash(&format!("aiostreams-jf:{scope}"))[..32].to_string()
}

fn user_id_for(uuid: &str, profile_id: &str) -> String {
    let key = if profile_id.is_empty() {
        uuid.to_string()
    } else {
        format!("{uuid}:{profile_id}")
    };
    get_simple_text_hash(&format!("jf-user:{key}"))[..32].to_string()
}

fn mint_token(payload: &TokenPayload) -> String {
    let json = serde_json::to_string(payload).unwrap_or_default();
    let b64 = to_url_safe_base64(json.as_bytes());
    let sig = hmac_sha256_hex(&GLOBAL_CONFIG.secret_key, &b64);
    format!("jf1.{b64}.{sig}")
}

fn verify_token(raw: &str) -> Option<TokenPayload> {
    let rest = raw.strip_prefix("jf1.")?;
    let (b64, sig) = rest.split_once('.')?;
    let expected = hmac_sha256_hex(&GLOBAL_CONFIG.secret_key, b64);
    if expected != sig {
        return None;
    }
    let bytes = from_url_safe_base64(b64).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn request_origin(headers: &HeaderMap) -> String {
    if std::env::var("BASE_URL")
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false)
    {
        return GLOBAL_CONFIG.base_url.trim_end_matches('/').to_string();
    }
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("http");
    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get(header::HOST))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("127.0.0.1:3000");
    format!("{proto}://{host}")
}

fn extract_auth_header(headers: &HeaderMap, query: &HashMap<String, String>) -> (Option<String>, JfClientInfo) {
    let mut token: Option<String> = None;
    let mut client = JfClientInfo {
        name: "AIOStreams".to_string(),
        device: "Browser".to_string(),
        device_id: "unknown".to_string(),
        version: AIOSTREAMS_VERSION.to_string(),
    };

    for hdr_name in ["x-emby-authorization", "authorization"] {
        if let Some(val) = headers.get(hdr_name).and_then(|v| v.to_str().ok()) {
            let trimmed = val.trim();
            if trimmed.starts_with("MediaBrowser") || trimmed.starts_with("Emby") {
                for part in trimmed.split(',') {
                    let part = part
                        .trim()
                        .trim_start_matches("MediaBrowser")
                        .trim_start_matches("Emby")
                        .trim();
                    if let Some((k, v)) = part.split_once('=') {
                        let key = k.trim().to_ascii_lowercase();
                        let unq = v.trim().trim_matches('"').to_string();
                        match key.as_str() {
                            "client" => client.name = unq,
                            "device" => client.device = unq,
                            "deviceid" => client.device_id = unq,
                            "version" => client.version = unq,
                            "token" if !unq.is_empty() => token = Some(unq),
                            _ => {}
                        }
                    }
                }
            } else if let Some(bearer) = trimmed.strip_prefix("Bearer ").or_else(|| trimmed.strip_prefix("bearer ")) {
                let b = bearer.trim();
                if !b.is_empty() && token.is_none() {
                    token = Some(b.to_string());
                }
            }
        }
    }

    for h in ["x-emby-token", "x-mediabrowser-token"] {
        if token.is_none() {
            if let Some(v) = headers.get(h).and_then(|x| x.to_str().ok()) {
                let t = v.trim();
                if !t.is_empty() {
                    token = Some(t.to_string());
                }
            }
        }
    }

    for k in ["api_key", "ApiKey", "token", "X-Emby-Token"] {
        if token.is_none() {
            if let Some(v) = query.get(k) {
                let t = v.trim();
                if !t.is_empty() {
                    token = Some(t.to_string());
                }
            }
        }
    }

    (token, client)
}

#[derive(Debug, Clone)]
enum MountKind {
    Root,
    Creds { uuid: String, encrypted_password: String, prefix: String },
    Alias { alias: String, prefix: String },
    Code { code: String, prefix: String },
}

fn detect_mount(uri_path: &str) -> MountKind {
    let trimmed = uri_path.trim_start_matches('/');
    let segs: Vec<&str> = trimmed.split('/').collect();
    if segs.first().copied() != Some("jellyfin") {
        return MountKind::Root;
    }
    match segs.get(1).copied() {
        Some("p") => {
            if let Some(code) = segs.get(2).copied().filter(|s| !s.is_empty()) {
                return MountKind::Code {
                    code: url_decode(code).unwrap_or_else(|_| code.into()).into_owned(),
                    prefix: format!("/jellyfin/p/{code}"),
                };
            }
            MountKind::Root
        }
        Some("u") => {
            if let Some(alias) = segs.get(2).copied().filter(|s| !s.is_empty()) {
                return MountKind::Alias {
                    alias: url_decode(alias).unwrap_or_else(|_| alias.into()).into_owned(),
                    prefix: format!("/jellyfin/u/{alias}"),
                };
            }
            MountKind::Root
        }
        Some(seg2) if seg2.len() >= 16 => {
            if let Some(seg3) = segs.get(2).copied().filter(|s| !s.is_empty()) {
                let uuid = url_decode(seg2).unwrap_or_else(|_| seg2.into()).into_owned();
                let enc = url_decode(seg3).unwrap_or_else(|_| seg3.into()).into_owned();
                if !matches!(
                    seg2,
                    "System" | "Users" | "QuickConnect" | "Items" | "Library" | "UserViews" | "UserItems" | "Shows" | "Movies" | "Genres" | "Persons" | "Search" | "Videos" | "Sessions" | "Devices" | "Playlists" | "PlayingItems" | "PlayedItems" | "UserPlayedItems" | "FavoriteItems" | "UserFavoriteItems" | "SyncPlay" | "LiveTv" | "MediaSegments" | "Localization" | "Branding" | "DisplayPreferences" | "Startup" | "Plugins" | "ScheduledTasks" | "Packages" | "Repositories" | "Notifications" | "Auth" | "Environment" | "Playback" | "Channels" | "Collections" | "Studios" | "Artists" | "Years" | "Trailers" | "MusicGenres" | "AIOStreams"
                ) {
                    return MountKind::Creds {
                        uuid,
                        encrypted_password: enc,
                        prefix: format!("/jellyfin/{seg2}/{seg3}"),
                    };
                }
            }
            MountKind::Root
        }
        _ => MountKind::Root,
    }
}

fn profiles_of(uuid: &str, ud: &UserData) -> Vec<JfProfile> {
    let owner_name = ud
        .extra
        .get("jellyfin")
        .and_then(|j| j.get("ownerName"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            ud.addon_name
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or("Owner")
        })
        .to_string();
    let owner_lock = ud
        .extra
        .get("jellyfin")
        .and_then(|j| j.get("ownerPin").or_else(|| j.get("pin")))
        .and_then(|v| v.as_str())
        .map(String::from);
    let mut out = vec![JfProfile {
        id: String::new(),
        name: owner_name,
        lock: owner_lock,
        avatar: ud.addon_logo.clone(),
        variant: None,
    }];
    if let Some(arr) = ud
        .extra
        .get("jellyfin")
        .and_then(|j| j.get("profiles"))
        .and_then(|v| v.as_array())
    {
        for p in arr {
            let id = p
                .get("id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            let name = p
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("Profile")
                .trim()
                .to_string();
            if id.is_empty() {
                continue;
            }
            out.push(JfProfile {
                id,
                name,
                lock: p.get("lock").or_else(|| p.get("pin")).and_then(|v| v.as_str()).map(String::from),
                avatar: p.get("avatar").and_then(|v| v.as_str()).map(String::from),
                variant: p.get("variant").and_then(|v| v.as_str()).map(String::from),
            });
        }
    }
    let _ = uuid;
    out
}

fn find_profile(uuid: &str, ud: &UserData, identifier: &str) -> Option<JfProfile> {
    let profiles = profiles_of(uuid, ud);
    if identifier.is_empty() {
        return profiles.into_iter().next();
    }
    profiles.into_iter().find(|p| {
        p.id.eq_ignore_ascii_case(identifier)
            || p.name.eq_ignore_ascii_case(identifier)
            || user_id_for(uuid, &p.id).eq_ignore_ascii_case(identifier)
    })
}

async fn resolve_mount_creds(state: &AppState, mount: &MountKind) -> Option<(String, String, String)> {
    match mount {
        MountKind::Root => None,
        MountKind::Creds {
            uuid,
            encrypted_password,
            prefix,
        } => Some((uuid.clone(), encrypted_password.clone(), prefix.clone())),
        MountKind::Alias { alias, prefix } => state
            .db
            .resolve_alias(alias)
            .await
            .ok()
            .flatten()
            .map(|(u, enc)| (u, enc, prefix.clone())),
        MountKind::Code { code, prefix } => {
            if let Ok(Some(v)) = state.db.get_kv_json("address_codes", code).await {
                let u = v.get("uuid").and_then(|x| x.as_str())?;
                let enc = v.get("encryptedPassword").and_then(|x| x.as_str())?;
                return Some((u.to_string(), enc.to_string(), prefix.clone()));
            }
            state
                .db
                .resolve_alias(code)
                .await
                .ok()
                .flatten()
                .map(|(u, enc)| (u, enc, prefix.clone()))
        }
    }
}

async fn resolve_context_optional(
    state: &AppState,
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    uri_path: &str,
) -> Option<JfContext> {
    let (token_opt, client) = extract_auth_header(headers, query);
    let mount = detect_mount(uri_path);
    let mount_prefix = match &mount {
        MountKind::Root => "/jellyfin".to_string(),
        MountKind::Creds { prefix, .. }
        | MountKind::Alias { prefix, .. }
        | MountKind::Code { prefix, .. } => prefix.clone(),
    };

    if let Some(tok) = token_opt {
        if let Some(payload) = verify_token(&tok) {
            if let Ok(user_data) = state.load_effective_user(&payload.u, &payload.p).await {
                let prof_id = payload.prof.as_deref().unwrap_or("");
                if let Some(profile) = find_profile(&payload.u, &user_data, prof_id) {
                    let user_id = user_id_for(&payload.u, &profile.id);
                    let scope_key = format!("{}|{}", payload.u, profile.id);
                    let mut c = client;
                    if !payload.c.is_empty() {
                        c.name = payload.c;
                    }
                    if !payload.d.is_empty() {
                        c.device_id = payload.d;
                    }
                    if !payload.dn.is_empty() {
                        c.device = payload.dn;
                    }
                    if !payload.v.is_empty() {
                        c.version = payload.v;
                    }
                    touch_session(&user_id, &profile.name, &scope_key, &c);
                    return Some(JfContext {
                        uuid: payload.u,
                        encrypted_password: payload.p,
                        user_data,
                        profile,
                        is_api_key: payload.a.is_some(),
                        client: c,
                        user_id,
                        scope_key,
                        mount_prefix,
                    });
                }
            }
        }
    }

    // Fallback: if mounted with explicit creds/alias, allow unauthenticated public routes or API-less requests? No, keep auth required for private routes, but optional context works for Images / Streams / PlaybackInfo.
    if let Some((uuid, enc, _)) = resolve_mount_creds(state, &mount).await {
        if let Ok(user_data) = state.load_effective_user(&uuid, &enc).await {
            if let Some(profile) = find_profile(&uuid, &user_data, "") {
                let user_id = user_id_for(&uuid, &profile.id);
                let scope_key = format!("{uuid}|{}", profile.id);
                return Some(JfContext {
                    uuid,
                    encrypted_password: enc,
                    user_data,
                    profile,
                    is_api_key: false,
                    client,
                    user_id,
                    scope_key,
                    mount_prefix,
                });
            }
        }
    }

    None
}

async fn resolve_context_required(
    state: &AppState,
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    uri_path: &str,
) -> Result<JfContext, Response> {
    if !GLOBAL_CONFIG.jellyfin_enabled {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "Message": "Jellyfin API is disabled" })),
        )
            .into_response());
    }
    let (token_opt, client) = extract_auth_header(headers, query);
    let mount = detect_mount(uri_path);
    let mount_prefix = match &mount {
        MountKind::Root => "/jellyfin".to_string(),
        MountKind::Creds { prefix, .. }
        | MountKind::Alias { prefix, .. }
        | MountKind::Code { prefix, .. } => prefix.clone(),
    };
    if let Some(tok) = token_opt {
        if let Some(payload) = verify_token(&tok) {
            if let Ok(user_data) = state.load_effective_user(&payload.u, &payload.p).await {
                let prof_id = payload.prof.as_deref().unwrap_or("");
                if let Some(profile) = find_profile(&payload.u, &user_data, prof_id) {
                    let user_id = user_id_for(&payload.u, &profile.id);
                    let scope_key = format!("{}|{}", payload.u, profile.id);
                    let mut c = client;
                    if !payload.c.is_empty() {
                        c.name = payload.c;
                    }
                    if !payload.d.is_empty() {
                        c.device_id = payload.d;
                    }
                    if !payload.dn.is_empty() {
                        c.device = payload.dn;
                    }
                    if !payload.v.is_empty() {
                        c.version = payload.v;
                    }
                    touch_session(&user_id, &profile.name, &scope_key, &c);
                    return Ok(JfContext {
                        uuid: payload.u,
                        encrypted_password: payload.p,
                        user_data,
                        profile,
                        is_api_key: payload.a.is_some(),
                        client: c,
                        user_id,
                        scope_key,
                        mount_prefix,
                    });
                }
            }
        }
    }
    Err((
        StatusCode::UNAUTHORIZED,
        Json(json!({ "Message": "Authentication required" })),
    )
        .into_response())
}

fn touch_session(user_id: &str, user_name: &str, scope_key: &str, client: &JfClientInfo) {
    let sid = get_simple_text_hash(&format!("{user_id}:{}", client.device_id))[..24].to_string();
    let now = Utc::now().to_rfc3339();
    if let Ok(mut map) = store().sessions.lock() {
        let entry = map.entry(sid.clone()).or_insert_with(|| SessionEntry {
            id: sid,
            user_id: user_id.to_string(),
            user_name: user_name.to_string(),
            scope_key: scope_key.to_string(),
            device_id: client.device_id.clone(),
            device_name: client.device.clone(),
            client_name: client.name.clone(),
            client_version: client.version.clone(),
            now_playing_id: None,
            position_ticks: 0,
            is_paused: false,
            last_activity: now.clone(),
        });
        entry.last_activity = now;
        entry.device_name = client.device.clone();
        entry.client_name = client.name.clone();
        entry.client_version = client.version.clone();
    }
}

fn disabled_check() -> Option<Response> {
    if !GLOBAL_CONFIG.jellyfin_enabled {
        Some(
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "Message": "Jellyfin API is disabled" })),
            )
                .into_response(),
        )
    } else {
        None
    }
}

fn user_policy_json(profile: &JfProfile) -> Value {
    let mut m = serde_json::Map::new();
    m.insert("IsAdministrator".to_string(), json!(profile.id.is_empty()));
    for k in [
        "IsHidden",
        "EnableCollectionManagement",
        "EnableSubtitleManagement",
        "EnableLyricManagement",
        "IsDisabled",
        "EnableRemoteControlOfOtherUsers",
        "EnableLiveTvManagement",
        "EnableAudioPlaybackTranscoding",
        "EnableVideoPlaybackTranscoding",
        "EnablePlaybackRemuxing",
        "ForceRemoteSourceTranscoding",
        "EnableContentDeletion",
        "EnableSyncTranscoding",
        "EnableMediaConversion",
        "EnablePublicSharing",
    ] {
        m.insert(k.to_string(), json!(false));
    }
    for k in [
        "EnableUserPreferenceAccess",
        "EnableSharedDeviceControl",
        "EnableRemoteAccess",
        "EnableLiveTvAccess",
        "EnableMediaPlayback",
        "EnableContentDownloading",
        "EnableAllDevices",
        "EnableAllChannels",
        "EnableAllFolders",
    ] {
        m.insert(k.to_string(), json!(true));
    }
    for k in [
        "BlockedTags",
        "AllowedTags",
        "AccessSchedules",
        "BlockUnratedItems",
        "EnableContentDeletionFromFolders",
        "EnabledDevices",
        "EnabledChannels",
        "EnabledFolders",
    ] {
        m.insert(k.to_string(), json!([]));
    }
    m.insert("InvalidLoginAttemptCount".to_string(), json!(0));
    m.insert("LoginAttemptsBeforeLockout".to_string(), json!(-1));
    m.insert("MaxActiveSessions".to_string(), json!(0));
    m.insert("RemoteClientBitrateLimit".to_string(), json!(0));
    m.insert("AuthenticationProviderId".to_string(), json!("AIOStreams"));
    m.insert("PasswordResetProviderId".to_string(), json!("AIOStreams"));
    m.insert("SyncPlayAccess".to_string(), json!("CreateAndJoinGroups"));
    Value::Object(m)
}

fn user_dto(uuid: &str, _ud: &UserData, profile: &JfProfile) -> Value {
    let uid = user_id_for(uuid, &profile.id);
    let sid = server_id(uuid);
    let now = Utc::now().to_rfc3339();
    json!({
        "Name": profile.name,
        "ServerId": sid,
        "ServerName": PRODUCT_NAME,
        "Id": uid,
        "HasPassword": true,
        "HasConfiguredPassword": true,
        "HasConfiguredEasyPassword": false,
        "EnableAutoLogin": true,
        "LastLoginDate": now,
        "LastActivityDate": now,
        "PrimaryImageTag": profile.avatar.as_ref().map(|a| get_simple_text_hash(a)[..16].to_string()),
        "Configuration": {
            "PlayDefaultAudioTrack": true,
            "DisplayMissingEpisodes": false,
            "SubtitleMode": "Default",
            "DisplayCollectionsView": false,
            "EnableLocalPassword": false,
            "OrderedViews": [],
            "LatestItemsExcludes": [],
            "MyMediaExcludes": [],
            "HidePlayedInLatest": true,
            "RememberAudioSelections": true,
            "RememberSubtitleSelections": true,
            "EnableNextEpisodeAutoPlay": true,
            "CastReceiverId": Value::Null
        },
        "Policy": user_policy_json(profile),
    })
}

fn auth_result_json(ctx: &JfContext) -> Value {
    let payload = TokenPayload {
        u: ctx.uuid.clone(),
        p: ctx.encrypted_password.clone(),
        prof: if ctx.profile.id.is_empty() {
            None
        } else {
            Some(ctx.profile.id.clone())
        },
        a: None,
        c: ctx.client.name.clone(),
        d: ctx.client.device_id.clone(),
        dn: ctx.client.device.clone(),
        v: ctx.client.version.clone(),
        iat: Utc::now().timestamp(),
    };
    let token = mint_token(&payload);
    let sid = get_simple_text_hash(&format!("{}:{}", ctx.user_id, ctx.client.device_id))[..24].to_string();
    let now = Utc::now().to_rfc3339();
    json!({
        "User": user_dto(&ctx.uuid, &ctx.user_data, &ctx.profile),
        "SessionInfo": {
            "PlayState": {
                "CanSeek": true,
                "IsPaused": false,
                "IsMuted": false,
                "RepeatMode": "RepeatNone",
                "PlaybackOrder": "Default"
            },
            "AdditionalUsers": [],
            "Capabilities": {
                "PlayableMediaTypes": ["Audio", "Video"],
                "SupportedCommands": [],
                "SupportsMediaControl": true,
                "SupportsPersistentIdentifier": true
            },
            "Id": sid,
            "UserId": ctx.user_id,
            "UserName": ctx.profile.name,
            "Client": ctx.client.name,
            "LastActivityDate": now,
            "LastPlaybackCheckIn": now,
            "DeviceName": ctx.client.device,
            "DeviceId": ctx.client.device_id,
            "ApplicationVersion": ctx.client.version,
            "IsActive": true,
            "SupportsMediaControl": true,
            "SupportsRemoteControl": false,
            "HasCustomDeviceName": false,
            "ServerId": server_id(&ctx.uuid)
        },
        "AccessToken": token,
        "ServerId": server_id(&ctx.uuid)
    })
}

fn encode_item_id(kind: &str, payload: &str) -> String {
    let raw = format!("{kind}:{payload}");
    get_simple_text_hash(&raw)[..32].to_string()
}

fn cache_item(desc: CachedDescriptor) -> String {
    let id = desc.item_id.clone();
    if let Ok(mut map) = store().items.lock() {
        if map.len() > 25_000 {
            map.clear();
        }
        map.insert(id.clone(), desc);
    }
    id
}

fn lookup_cached_item(id: &str) -> Option<CachedDescriptor> {
    store().items.lock().ok()?.get(id).cloned()
}

async fn load_watch_map(state: &AppState, scope_key: &str) -> HashMap<String, WatchEntry> {
    let raw = state
        .db
        .get_kv_json("jellyfin_watch", scope_key)
        .await
        .ok()
        .flatten();
    raw.and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

async fn save_watch_map(state: &AppState, scope_key: &str, map: &HashMap<String, WatchEntry>) {
    if let Ok(val) = serde_json::to_value(map) {
        let _ = state.db.set_kv_json("jellyfin_watch", scope_key, val).await;
    }
}

async fn load_playlists(state: &AppState, scope_key: &str) -> Vec<PlaylistRecord> {
    let raw = state
        .db
        .get_kv_json("jellyfin_playlists", scope_key)
        .await
        .ok()
        .flatten();
    raw.and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default()
}

async fn save_playlists(state: &AppState, scope_key: &str, lists: &[PlaylistRecord]) {
    if let Ok(val) = serde_json::to_value(lists) {
        let _ = state
            .db
            .set_kv_json("jellyfin_playlists", scope_key, val)
            .await;
    }
}

fn push_ws_scope(scope_key: &str, msg_type: &str, data: Value) {
    let frame = json!({
        "MessageType": msg_type,
        "Data": data,
    })
    .to_string();
    if let Ok(mut map) = store().scope_sockets.lock() {
        if let Some(list) = map.get_mut(scope_key) {
            list.retain(|(_, tx)| tx.send(frame.clone()).is_ok());
        }
    }
}

fn push_ws_client(user_id: &str, device_id: &str, msg_type: &str, data: Value) {
    let frame = json!({
        "MessageType": msg_type,
        "Data": data,
    })
    .to_string();
    let key = format!("{user_id}|{device_id}");
    if let Ok(mut map) = store().client_sockets.lock() {
        if let Some(list) = map.get_mut(&key) {
            list.retain(|tx| tx.send(frame.clone()).is_ok());
        }
    }
}

fn user_data_dto(entry: Option<&WatchEntry>, runtime_ms: Option<f64>, item_id: &str) -> Value {
    let e = entry.cloned().unwrap_or_default();
    let total_ticks = runtime_ms.map(|ms| (ms as i64) * TICKS_PER_MS).filter(|&t| t > 0);
    let pct = match (e.playback_position_ticks, total_ticks) {
        (pos, Some(tot)) if pos > 0 && tot > 0 => ((pos as f64 / tot as f64) * 100.0).min(100.0),
        _ => 0.0,
    };
    json!({
        "PlaybackPositionTicks": e.playback_position_ticks,
        "PlayCount": e.play_count,
        "IsFavorite": e.is_favorite,
        "Played": e.played,
        "PlayedPercentage": pct,
        "UnplayedItemCount": if e.played { 0 } else { 1 },
        "LastPlayedDate": e.last_played_date,
        "Key": item_id,
        "ItemId": item_id,
    })
}

fn item_dto_from_desc(desc: &CachedDescriptor, ctx: &JfContext, watch: &HashMap<String, WatchEntry>) -> Value {
    let is_series = desc.media_type == "series" && desc.episode_number.is_none();
    let is_ep = desc.episode_number.is_some();
    let item_type = if desc.is_live {
        "TvChannel"
    } else if is_ep {
        "Episode"
    } else if is_series {
        "Series"
    } else if desc.media_type == "channel" {
        "Channel"
    } else {
        "Movie"
    };
    let mut image_tags = serde_json::Map::new();
    if let Some(ref p) = desc.poster {
        image_tags.insert("Primary".to_string(), Value::String(get_simple_text_hash(p)[..16].to_string()));
    }
    if let Some(ref l) = desc.logo {
        image_tags.insert("Logo".to_string(), Value::String(get_simple_text_hash(l)[..16].to_string()));
    }
    let backdrop_tags: Vec<Value> = desc
        .backdrop
        .as_ref()
        .map(|b| vec![Value::String(get_simple_text_hash(b)[..16].to_string())])
        .unwrap_or_default();
    let entry = watch.get(&desc.item_id).or_else(|| watch.get(&desc.stremio_id));
    let mut provider_ids = serde_json::Map::new();
    if desc.stremio_id.starts_with("tt") {
        let base_imdb = desc.stremio_id.split(':').next().unwrap_or(&desc.stremio_id);
        provider_ids.insert("Imdb".to_string(), Value::String(base_imdb.to_string()));
    } else if let Some(tmdb) = desc.stremio_id.strip_prefix("tmdb:") {
        let base_tmdb = tmdb.split(':').next().unwrap_or(tmdb);
        provider_ids.insert("Tmdb".to_string(), Value::String(base_tmdb.to_string()));
    }

    let mut obj = json!({
        "Name": desc.name,
        "ServerId": server_id(&ctx.uuid),
        "Id": desc.item_id,
        "Type": item_type,
        "MediaType": if item_type == "Series" { Value::Null } else { Value::String("Video".to_string()) },
        "IsFolder": is_series,
        "Overview": desc.overview,
        "ProductionYear": desc.year,
        "CommunityRating": desc.rating,
        "Genres": desc.genres,
        "RunTimeTicks": desc.runtime_ms.map(|ms| (ms as i64) * TICKS_PER_MS),
        "ImageTags": image_tags,
        "BackdropImageTags": backdrop_tags,
        "ProviderIds": provider_ids,
        "UserData": user_data_dto(entry, desc.runtime_ms, &desc.item_id),
        "CanDelete": false,
        "CanDownload": !is_series,
        "SupportsSync": false,
        "PlayAccess": "Full",
        "LocationType": "Virtual",
        "CollectionType": if is_series { Some("tvshows") } else { None },
        "ParentId": desc.parent_id,
    });
    if is_ep {
        if let Some(map) = obj.as_object_mut() {
            map.insert("SeriesId".to_string(), json!(desc.series_id));
            map.insert("SeriesName".to_string(), json!(desc.series_name));
            map.insert("ParentIndexNumber".to_string(), json!(desc.season_number.unwrap_or(1)));
            map.insert("IndexNumber".to_string(), json!(desc.episode_number.unwrap_or(1)));
        }
    }
    obj
}

fn descriptor_from_preview(p: &MetaPreview, parent_view_id: Option<&str>) -> CachedDescriptor {
    let year = p
        .release_info
        .as_ref()
        .and_then(|v| {
            v.as_i64().or_else(|| {
                v.as_str()
                    .and_then(|s| s.get(..4))
                    .and_then(|s| s.parse::<i64>().ok())
            })
        });
    let rating = p
        .imdb_rating
        .as_ref()
        .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())));
    let item_id = encode_item_id("item", &format!("{}|{}", p.meta_type, p.id));
    let desc = CachedDescriptor {
        item_id,
        stremio_id: p.id.clone(),
        media_type: p.meta_type.clone(),
        name: p.name.clone().unwrap_or_else(|| p.id.clone()),
        overview: p.description.clone(),
        year,
        rating,
        genres: p.genres.clone().unwrap_or_default(),
        runtime_ms: None,
        poster: p.poster.clone(),
        backdrop: p.extra.get("background").and_then(|v| v.as_str()).map(String::from),
        logo: p.extra.get("logo").and_then(|v| v.as_str()).map(String::from),
        series_id: None,
        series_name: None,
        season_number: None,
        episode_number: None,
        parent_id: parent_view_id.map(String::from),
        is_live: p.meta_type == "tv" || p.meta_type == "channel",
    };
    cache_item(desc.clone());
    desc
}

fn descriptor_from_meta(m: &Meta, item_id_override: Option<String>) -> CachedDescriptor {
    let year = m
        .release_info
        .as_ref()
        .and_then(|v| {
            v.as_i64().or_else(|| {
                v.as_str()
                    .and_then(|s| s.get(..4))
                    .and_then(|s| s.parse::<i64>().ok())
            })
        });
    let rating = m
        .extra
        .get("imdbRating")
        .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok())));
    let runtime_ms = m
        .runtime
        .as_ref()
        .and_then(|v| {
            v.as_f64()
                .map(|n| n * 60_000.0)
                .or_else(|| v.as_str().and_then(parse_runtime_ms))
        });
    let item_id = item_id_override.unwrap_or_else(|| encode_item_id("item", &format!("{}|{}", m.meta_type, m.id)));
    let desc = CachedDescriptor {
        item_id,
        stremio_id: m.id.clone(),
        media_type: m.meta_type.clone(),
        name: m.name.clone().unwrap_or_else(|| m.id.clone()),
        overview: m.description.clone(),
        year,
        rating,
        genres: m.genres.clone().unwrap_or_default(),
        runtime_ms,
        poster: m.poster.clone(),
        backdrop: m.background.clone(),
        logo: m.logo.clone(),
        series_id: None,
        series_name: None,
        season_number: None,
        episode_number: None,
        parent_id: None,
        is_live: m.meta_type == "tv" || m.meta_type == "channel",
    };
    cache_item(desc.clone());
    desc
}

fn parse_runtime_ms(raw: &str) -> Option<f64> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if let Ok(mins) = trimmed.trim_end_matches("min").trim().parse::<f64>() {
        return Some(mins * 60_000.0);
    }
    None
}

fn view_id_for(cat: &ManifestCatalog) -> String {
    encode_item_id("view", &format!("{}|{}", cat.catalog_type, cat.id))
}

fn collection_type_for(media_type: &str) -> &'static str {
    match media_type {
        "series" | "anime" => "tvshows",
        "tv" | "channel" => "livetv",
        _ => "movies",
    }
}

async fn init_engine(ctx: &JfContext) -> Result<AioStreams, Response> {
    let mut engine = AioStreams::new(ctx.effective_user_data(), AioStreamsOptions::default());
    engine.initialise().await.map_err(|e| {
        (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "Message": format!("Addon initialisation failed: {e}") })),
        )
            .into_response()
    })?;
    Ok(engine)
}

fn filter_catalogs(engine: &AioStreams) -> Vec<ManifestCatalog> {
    engine
        .final_catalogs
        .iter()
        .take(jf_max_libraries())
        .cloned()
        .collect()
}

// ============================================================================
// Item Resolution & Library Helpers
// ============================================================================

async fn resolve_descriptor_for_id(
    ctx: &JfContext,
    item_id: &str,
) -> Option<CachedDescriptor> {
    if let Some(d) = lookup_cached_item(item_id) {
        return Some(d);
    }
    // Check if the item_id looks like a raw imdb / tmdb stremio id (e.g. tt1234567)
    if item_id.starts_with("tt") || item_id.contains(':') {
        let media_type = if item_id.contains(':') { "series" } else { "movie" };
        if let Ok(engine) = init_engine(ctx).await {
            if let Ok(meta) = engine.get_meta(media_type, item_id.split(':').next().unwrap_or(item_id)).await {
                return Some(descriptor_from_meta(&meta, Some(item_id.to_string())));
            }
        }
    }
    None
}

async fn resolve_streams_memo(
    ctx: &JfContext,
    desc: &CachedDescriptor,
) -> Result<StreamMemo, Response> {
    let key = format!("{}|{}", ctx.scope_key, desc.item_id);
    let now = Utc::now().timestamp();
    let ttl = jf_stream_cache_ttl();
    if ttl > 0 {
        if let Ok(guard) = store().stream_memos.lock() {
            if let Some(existing) = guard.get(&key) {
                if now - existing.created_at < ttl {
                    return Ok(existing.clone());
                }
            }
        }
    }

    let mut engine = init_engine(ctx).await?;
    let media_type = if desc.episode_number.is_some() || desc.media_type == "series" {
        "series"
    } else if desc.media_type == "tv" || desc.media_type == "channel" {
        "tv"
    } else {
        "movie"
    };
    let resp = engine
        .get_streams(&desc.stremio_id, media_type)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "Message": format!("Stream resolution failed: {e}") })),
            )
                .into_response()
        })?;
    let max_v = jf_max_versions();
    let streams: Vec<ParsedStream> = resp
        .data
        .streams
        .into_iter()
        .filter(|s| s.url.is_some() || s.external_url.is_some())
        .take(if max_v == 0 { 50 } else { max_v })
        .collect();

    let runtime_ms = streams
        .iter()
        .find_map(|s| s.duration.map(|d| (d as f64) * 1000.0))
        .or(desc.runtime_ms)
        .unwrap_or(0.0);

    let memo = StreamMemo {
        streams,
        runtime_ms,
        created_at: now,
    };
    if let Ok(mut guard) = store().stream_memos.lock() {
        if guard.len() > 2000 {
            guard.clear();
        }
        guard.insert(key, memo.clone());
    }
    Ok(memo)
}

fn build_media_sources(
    ctx: &JfContext,
    headers: &HeaderMap,
    desc: &CachedDescriptor,
    streams: &[ParsedStream],
    runtime_ms: f64,
    token_q: &str,
) -> Vec<Value> {
    let base = ctx.base_url(headers);
    let runtime_ticks = if runtime_ms > 0.0 {
        Some((runtime_ms as i64) * TICKS_PER_MS)
    } else {
        None
    };

    streams
        .iter()
        .enumerate()
        .map(|(idx, s)| {
            let msid = format!("{}_{idx}", desc.item_id);
            let filename = s
                .filename
                .clone()
                .or_else(|| s.parsed_file.as_ref().and_then(|pf| pf.title.clone()))
                .unwrap_or_else(|| desc.name.clone());
            let mut label_parts = Vec::new();
            if let Some(ref pf) = s.parsed_file {
                if let Some(ref r) = pf.resolution {
                    label_parts.push(r.clone());
                }
                if let Some(ref q) = pf.quality {
                    label_parts.push(q.clone());
                }
                if let Some(ref enc) = pf.encode {
                    label_parts.push(enc.clone());
                }
            }
            let display_name = if label_parts.is_empty() {
                filename.clone()
            } else {
                format!("[{}] {}", label_parts.join(" "), filename)
            };
            let ext = filename
                .rsplit('.')
                .next()
                .filter(|e| e.len() <= 5 && e.chars().all(|c| c.is_ascii_alphanumeric()))
                .unwrap_or("mkv")
                .to_ascii_lowercase();

            let mut media_streams = vec![json!({
                "Codec": s.parsed_file.as_ref().and_then(|pf| pf.encode.clone()).unwrap_or_else(|| "h264".to_string()),
                "Type": "Video",
                "Index": 0,
                "IsInterlaced": false,
                "IsDefault": true,
                "IsForced": false,
                "BitRate": s.bitrate,
                "DisplayTitle": label_parts.first().cloned().unwrap_or_else(|| "Video".to_string()),
            })];

            if let Some(ref pf) = s.parsed_file {
                if let Some(ref audios) = pf.audio_tracks {
                    for (ai, a) in audios.iter().enumerate() {
                        media_streams.push(json!({
                            "Codec": a.codec.clone().unwrap_or_else(|| "aac".to_string()),
                            "Language": a.lang.clone().unwrap_or_else(|| "und".to_string()),
                            "Type": "Audio",
                            "Index": ai + 1,
                            "IsDefault": a.default.unwrap_or(ai == 0),
                            "IsForced": false,
                            "Channels": 2,
                            "DisplayTitle": a.lang.clone().unwrap_or_else(|| format!("Audio {}", ai + 1)),
                        }));
                    }
                } else {
                    media_streams.push(json!({
                        "Codec": "aac",
                        "Language": "eng",
                        "Type": "Audio",
                        "Index": 1,
                        "IsDefault": true,
                        "IsForced": false,
                        "Channels": 2,
                        "DisplayTitle": "Default Audio"
                    }));
                }
            }

            let sub_offset = media_streams.len();
            if let Some(ref subs) = s.subtitles {
                for (si, sub) in subs.iter().enumerate() {
                    let sidx = sub_offset + si;
                    media_streams.push(json!({
                        "Codec": "srt",
                        "Language": sub.lang,
                        "Type": "Subtitle",
                        "Index": sidx,
                        "IsDefault": si == 0,
                        "IsForced": false,
                        "IsExternal": true,
                        "DeliveryMethod": "External",
                        "DeliveryUrl": format!(
                            "{}/Videos/{}/{}/Subtitles/{}/0/Stream.srt{}",
                            base, desc.item_id, msid, sidx, token_q
                        ),
                        "DisplayTitle": sub.lang
                    }));
                }
            }

            let stream_url = if token_q.is_empty() {
                format!("{base}/Videos/{}/stream.{ext}?MediaSourceId={msid}", desc.item_id)
            } else {
                format!("{base}/Videos/{}/stream.{ext}{token_q}&MediaSourceId={msid}", desc.item_id)
            };

            json!({
                "Protocol": "Http",
                "Id": msid,
                "Path": stream_url,
                "Type": "Default",
                "Container": ext,
                "Size": s.size,
                "Name": display_name,
                "IsRemote": true,
                "RunTimeTicks": runtime_ticks,
                "SupportsTranscoding": false,
                "SupportsDirectStream": true,
                "SupportsDirectPlay": true,
                "IsInfiniteStream": desc.is_live,
                "RequiresOpening": false,
                "RequiresClosing": false,
                "DirectStreamUrl": format!("/Videos/{}/stream.{ext}?MediaSourceId={msid}&Static=true", desc.item_id),
                "MediaStreams": media_streams,
                "Bitrate": s.bitrate,
                "DefaultAudioStreamIndex": 1,
            })
        })
        .collect()
}

// ============================================================================
// System, Branding, Localization & DisplayPreferences Routes
// ============================================================================

async fn root_info() -> impl IntoResponse {
    Redirect::temporary("/jellyfin/web")
}

async fn web_index() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({
            "Name": PRODUCT_NAME,
            "Version": jf_version(),
            "Message": "Use any Jellyfin client or /System/Info/Public"
        })),
    )
}

async fn web_manifest() -> impl IntoResponse {
    Json(json!({
        "name": PRODUCT_NAME,
        "short_name": PRODUCT_NAME,
        "display": "standalone",
        "start_url": "/jellyfin/web",
    }))
}

async fn system_info_public(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if let Some(r) = disabled_check() {
        return r;
    }
    let ctx_opt = resolve_context_optional(&state, &headers, &query, uri.path()).await;
    let sid = ctx_opt
        .as_ref()
        .map(|c| server_id(&c.uuid))
        .unwrap_or_else(|| server_id("public"));
    let base = ctx_opt
        .as_ref()
        .map(|c| c.base_url(&headers))
        .unwrap_or_else(|| format!("{}/jellyfin", request_origin(&headers)));
    Json(json!({
        "LocalAddress": base,
        "ServerName": ctx_opt
            .as_ref()
            .and_then(|c| c.user_data.addon_name.clone())
            .unwrap_or_else(|| PRODUCT_NAME.to_string()),
        "Version": jf_version(),
        "ProductName": PRODUCT_NAME,
        "OperatingSystem": "Linux",
        "Id": sid,
        "StartupWizardCompleted": true,
    }))
    .into_response()
}

async fn system_info(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    Json(json!({
        "LocalAddress": ctx.base_url(&headers),
        "ServerName": ctx.user_data.addon_name.clone().unwrap_or_else(|| PRODUCT_NAME.to_string()),
        "Version": jf_version(),
        "ProductName": PRODUCT_NAME,
        "OperatingSystem": "Linux",
        "Id": server_id(&ctx.uuid),
        "StartupWizardCompleted": true,
        "HasPendingRestart": false,
        "IsShuttingDown": false,
        "SupportsLibraryMonitor": false,
        "WebSocketPortNumber": GLOBAL_CONFIG.port,
        "CanSelfRestart": false,
        "CanLaunchWebBrowser": false,
        "HasUpdateAvailable": false,
        "EncoderLocation": "None",
        "SystemArchitecture": "X64",
    }))
    .into_response()
}

async fn system_ping() -> impl IntoResponse {
    Json(PRODUCT_NAME)
}

async fn system_endpoint() -> impl IntoResponse {
    Json(json!({ "IsLocal": false, "IsInNetwork": false }))
}

async fn system_configuration() -> impl IntoResponse {
    Json(json!({
        "EnableCaseSensitiveItemIds": true,
        "EnableExternalContentInSuggestions": false,
        "EnableLegacyAuthorization": true,
        "QuickConnectAvailable": true,
        "UICulture": "en-US",
        "EnableMetrics": false,
        "StartupWizardCompleted": true,
    }))
}

async fn branding_configuration() -> impl IntoResponse {
    Json(json!({
        "LoginDisclaimer": "",
        "CustomCss": "",
        "SplashscreenEnabled": false,
    }))
}

async fn branding_css() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "text/css; charset=utf-8")], "")
}

async fn localization_cultures() -> impl IntoResponse {
    Json(json!([{
        "Name": "English (United States)",
        "DisplayName": "English (United States)",
        "TwoLetterISOLanguageName": "en",
        "ThreeLetterISOLanguageName": "eng",
        "ThreeLetterISOLanguageNames": ["eng"]
    }]))
}

async fn localization_countries() -> impl IntoResponse {
    Json(json!([{
        "Name": "US",
        "DisplayName": "United States",
        "TwoLetterISORegionName": "US",
        "ThreeLetterISORegionName": "USA"
    }]))
}

async fn localization_options() -> impl IntoResponse {
    Json(json!([{ "Name": "English (United States)", "Value": "en-US" }]))
}

async fn localization_parental_ratings() -> impl IntoResponse {
    Json(json!([]))
}

async fn get_display_preferences(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(pref_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let client = query.get("client").cloned().unwrap_or_else(|| "emby".to_string());
    let key = format!("{}|{}|{}", ctx.scope_key, pref_id, client);
    let stored = state
        .db
        .get_kv_json("jellyfin_prefs", &key)
        .await
        .ok()
        .flatten();
    if let Some(val) = stored {
        return Json(val).into_response();
    }
    Json(json!({
        "Id": pref_id,
        "ViewType": Value::Null,
        "SortBy": "SortName",
        "IndexBy": Value::Null,
        "RememberIndexing": false,
        "PrimaryImageHeight": 250,
        "PrimaryImageWidth": 250,
        "CustomPrefs": {},
        "ScrollDirection": "Horizontal",
        "ShowBackdrop": true,
        "RememberSorting": false,
        "SortOrder": "Ascending",
        "ShowSidebar": false,
        "Client": client,
    }))
    .into_response()
}

async fn post_display_preferences(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(pref_id): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    if !ctx.profile.id.is_empty() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "Message": "Only the owner sets these" })),
        )
            .into_response();
    }
    let client = query.get("client").cloned().unwrap_or_else(|| "emby".to_string());
    let key = format!("{}|{}|{}", ctx.scope_key, pref_id, client);
    let _ = state.db.set_kv_json("jellyfin_prefs", &key, body).await;
    StatusCode::NO_CONTENT.into_response()
}

// ============================================================================
// Users, Auth, Sessions, Devices & QuickConnect Routes
// ============================================================================

async fn users_public(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if let Some(r) = disabled_check() {
        return r;
    }
    let Some(ctx) = resolve_context_optional(&state, &headers, &query, uri.path()).await else {
        return Json(json!([])).into_response();
    };
    let profiles = profiles_of(&ctx.uuid, &ctx.user_data);
    let list: Vec<Value> = profiles
        .iter()
        .map(|p| user_dto(&ctx.uuid, &ctx.user_data, p))
        .collect();
    Json(list).into_response()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AuthByNameBody {
    #[serde(alias = "username")]
    username: Option<String>,
    #[serde(alias = "pw", alias = "Pw", alias = "password", alias = "Password")]
    pw: Option<String>,
    #[serde(default, alias = "pin")]
    pin: Option<String>,
}

async fn users_authenticate_by_name(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Json(body): Json<AuthByNameBody>,
) -> Response {
    if let Some(r) = disabled_check() {
        return r;
    }
    let (_, client) = extract_auth_header(&headers, &query);
    let username = body.username.unwrap_or_default().trim().to_string();
    let pw = body.pw.unwrap_or_default();
    if pw.is_empty() && body.pin.as_deref().unwrap_or("").is_empty() {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "Message": "Invalid username or password" })),
        )
            .into_response();
    }

    let mount = detect_mount(uri.path());
    let (uuid, raw_pw, enc_pw, user_data, prof_ident) = match resolve_mount_creds(&state, &mount).await {
        Some((u, enc, _)) => {
            if let Ok(ud) = state.load_effective_user(&u, &enc).await {
                if !pw.is_empty() && state.db.verify_user(&u, &pw).await.is_ok() {
                    let encrypted = encrypt_string(&pw, None).unwrap_or(enc);
                    (u, pw, encrypted, ud, username)
                } else if let Some(pin) = body.pin.as_deref().filter(|s| s.len() >= 6) {
                    if let Some(prof) = find_profile(&u, &ud, &username) {
                        if prof.lock.as_deref() == Some(pin) {
                            (u, enc.clone(), enc, ud, prof.id)
                        } else {
                            return (StatusCode::UNAUTHORIZED, Json(json!({ "Message": "Invalid username or password" }))).into_response();
                        }
                    } else {
                        return (StatusCode::UNAUTHORIZED, Json(json!({ "Message": "Invalid username or password" }))).into_response();
                    }
                } else {
                    return (StatusCode::UNAUTHORIZED, Json(json!({ "Message": "Invalid username or password" }))).into_response();
                }
            } else {
                return (StatusCode::UNAUTHORIZED, Json(json!({ "Message": "Invalid username or password" }))).into_response();
            }
        }
        None => {
            // Username can be `<uuid>`, `<uuid>/<profile>`, or `<alias>`
            let (candidate_user, prof_hint) = username
                .split_once('/')
                .map(|(a, b)| (a.trim().to_string(), b.trim().to_string()))
                .unwrap_or_else(|| (username.clone(), String::new()));

            let resolved_uuid = match state.db.resolve_alias(&candidate_user).await {
                Ok(Some((u, _))) => u,
                _ => candidate_user.clone(),
            };
            if state.db.verify_user(&resolved_uuid, &pw).await.is_err() {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "Message": "Invalid username or password" })),
                )
                    .into_response();
            }
            let Ok(enc) = encrypt_string(&pw, None) else {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "Message": "Encryption failure" })),
                )
                    .into_response();
            };
            let Ok(ud) = state.load_effective_user(&resolved_uuid, &enc).await else {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "Message": "Invalid username or password" })),
                )
                    .into_response();
            };
            (resolved_uuid, pw, enc, ud, prof_hint)
        }
    };

    let _ = raw_pw;
    let Some(profile) = find_profile(&uuid, &user_data, &prof_ident) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "Message": "Invalid username or password" })),
        )
            .into_response();
    };

    if let Some(ref lock) = profile.lock {
        if !lock.is_empty() && body.pin.as_deref() != Some(lock.as_str()) {
            // Only enforce PIN if explicitly supplied wrong or required for locked profile
            if body.pin.is_some() {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "Message": "Wrong PIN for this profile" })),
                )
                    .into_response();
            }
        }
    }

    let user_id = user_id_for(&uuid, &profile.id);
    let scope_key = format!("{uuid}|{}", profile.id);
    let ctx = JfContext {
        uuid,
        encrypted_password: enc_pw,
        user_data,
        profile,
        is_api_key: false,
        client: client.clone(),
        user_id: user_id.clone(),
        scope_key: scope_key.clone(),
        mount_prefix: match mount {
            MountKind::Creds { prefix, .. }
            | MountKind::Alias { prefix, .. }
            | MountKind::Code { prefix, .. } => prefix,
            MountKind::Root => "/jellyfin".to_string(),
        },
    };
    touch_session(&ctx.user_id, &ctx.profile.name, &ctx.scope_key, &ctx.client);
    Json(auth_result_json(&ctx)).into_response()
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AuthQuickConnectBody {
    #[serde(alias = "secret")]
    secret: String,
}

async fn users_authenticate_quick_connect(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Json(body): Json<AuthQuickConnectBody>,
) -> Response {
    if let Some(r) = disabled_check() {
        return r;
    }
    let (_, client) = extract_auth_header(&headers, &query);
    let entry_opt = {
        let map = store().quick_connect.lock().ok();
        map.and_then(|m| m.get(body.secret.trim()).cloned())
    };
    let Some(entry) = entry_opt else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "Message": "Unknown Quick Connect secret" })),
        )
            .into_response();
    };
    let (Some(uuid), Some(enc)) = (entry.uuid, entry.encrypted_password) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "Message": "Quick Connect not yet approved" })),
        )
            .into_response();
    };
    let Ok(user_data) = state.load_effective_user(&uuid, &enc).await else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "Message": "Configuration is no longer valid" })),
        )
            .into_response();
    };
    let prof_id = entry.profile.as_deref().unwrap_or("");
    let Some(profile) = find_profile(&uuid, &user_data, prof_id) else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "Message": "Unknown profile" })),
        )
            .into_response();
    };
    let user_id = user_id_for(&uuid, &profile.id);
    let scope_key = format!("{uuid}|{}", profile.id);
    let mount = detect_mount(uri.path());
    let ctx = JfContext {
        uuid,
        encrypted_password: enc,
        user_data,
        profile,
        is_api_key: false,
        client,
        user_id,
        scope_key,
        mount_prefix: match mount {
            MountKind::Creds { prefix, .. }
            | MountKind::Alias { prefix, .. }
            | MountKind::Code { prefix, .. } => prefix,
            MountKind::Root => "/jellyfin".to_string(),
        },
    };
    touch_session(&ctx.user_id, &ctx.profile.name, &ctx.scope_key, &ctx.client);
    // Remove used QC entry
    if let Ok(mut map) = store().quick_connect.lock() {
        map.remove(body.secret.trim());
    }
    Json(auth_result_json(&ctx)).into_response()
}

async fn users_me(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    if ctx.is_api_key {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "Message": "API keys have no user" })),
        )
            .into_response();
    }
    Json(user_dto(&ctx.uuid, &ctx.user_data, &ctx.profile)).into_response()
}

async fn users_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let profiles = profiles_of(&ctx.uuid, &ctx.user_data);
    let out: Vec<Value> = profiles
        .iter()
        .map(|p| user_dto(&ctx.uuid, &ctx.user_data, p))
        .collect();
    Json(out).into_response()
}

async fn users_by_id(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(user_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let prof = find_profile(&ctx.uuid, &ctx.user_data, &user_id).unwrap_or_else(|| ctx.profile.clone());
    Json(user_dto(&ctx.uuid, &ctx.user_data, &prof)).into_response()
}

async fn users_config_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let stored = state
        .db
        .get_kv_json("jellyfin_user_cfg", &ctx.scope_key)
        .await
        .ok()
        .flatten();
    if let Some(v) = stored {
        return Json(v).into_response();
    }
    Json(user_dto(&ctx.uuid, &ctx.user_data, &ctx.profile)
        .get("Configuration")
        .cloned()
        .unwrap_or_else(|| json!({})))
    .into_response()
}

async fn users_config_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Json(body): Json<Value>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    if !ctx.profile.id.is_empty() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "Message": "Only the owner sets these" })),
        )
            .into_response();
    }
    let _ = state
        .db
        .set_kv_json("jellyfin_user_cfg", &ctx.scope_key, body)
        .await;
    StatusCode::NO_CONTENT.into_response()
}

async fn no_content_authed(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if let Err(r) = resolve_context_required(&state, &headers, &query, uri.path()).await {
        return r;
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn sessions_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let sessions: Vec<Value> = store()
        .sessions
        .lock()
        .map(|m| {
            m.values()
                .filter(|s| s.scope_key == ctx.scope_key)
                .map(|s| {
                    json!({
                        "Id": s.id,
                        "UserId": s.user_id,
                        "UserName": s.user_name,
                        "Client": s.client_name,
                        "DeviceId": s.device_id,
                        "DeviceName": s.device_name,
                        "ApplicationVersion": s.client_version,
                        "LastActivityDate": s.last_activity,
                        "IsActive": true,
                        "SupportsRemoteControl": false,
                        "PlayState": {
                            "PositionTicks": s.position_ticks,
                            "IsPaused": s.is_paused,
                            "CanSeek": true,
                            "RepeatMode": "RepeatNone"
                        },
                        "NowPlayingItem": s.now_playing_id.as_ref().and_then(|id| lookup_cached_item(id)).map(|d| json!({
                            "Id": d.item_id,
                            "Name": d.name,
                            "Type": if d.media_type == "series" { "Episode" } else { "Movie" }
                        }))
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Json(sessions).into_response()
}

async fn devices_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let items: Vec<Value> = store()
        .sessions
        .lock()
        .map(|m| {
            m.values()
                .filter(|s| s.scope_key == ctx.scope_key)
                .map(|s| {
                    json!({
                        "Name": s.device_name,
                        "Id": s.device_id,
                        "LastUserName": s.user_name,
                        "AppName": s.client_name,
                        "AppVersion": s.client_version,
                        "LastUserId": s.user_id,
                        "DateLastActivity": s.last_activity,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Json(json!({ "Items": items, "TotalRecordCount": items.len(), "StartIndex": 0 })).into_response()
}

async fn devices_info(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    Json(json!({
        "Name": ctx.client.device,
        "Id": ctx.client.device_id,
        "LastUserName": ctx.profile.name,
        "AppName": ctx.client.name,
        "AppVersion": ctx.client.version,
        "LastUserId": ctx.user_id,
    }))
    .into_response()
}

async fn devices_options_get() -> impl IntoResponse {
    Json(json!({ "CustomName": Value::Null }))
}

fn qc_to_result(e: &QuickConnectEntry) -> Value {
    json!({
        "Authenticated": e.uuid.is_some(),
        "Secret": e.secret,
        "Code": e.code,
        "DeviceId": e.device_id,
        "DeviceName": e.device_name,
        "AppName": e.app_name,
        "AppVersion": e.app_version,
        "DateAdded": e.date_added,
    })
}

fn prune_quick_connect(map: &mut HashMap<String, QuickConnectEntry>) {
    let cutoff = Utc::now().timestamp() - QUICK_CONNECT_TTL_SECS;
    map.retain(|_, v| v.created_at >= cutoff);
}

async fn quickconnect_enabled() -> impl IntoResponse {
    Json(GLOBAL_CONFIG.jellyfin_enabled)
}

async fn quickconnect_initiate(
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if let Some(r) = disabled_check() {
        return r;
    }
    let (_, client) = extract_auth_header(&headers, &query);
    let now = Utc::now();
    let secret = generate_uuid().replace('-', "");
    let raw_hash = get_simple_text_hash(&format!("{}:{}", secret, now.timestamp_nanos_opt().unwrap_or(0)));
    let num = u32::from_str_radix(&raw_hash[..8], 16).unwrap_or(123456) % 900_000 + 100_000;
    let code = format!("{num:06}");
    let entry = QuickConnectEntry {
        secret: secret.clone(),
        code,
        device_id: client.device_id,
        device_name: client.device,
        app_name: client.name,
        app_version: client.version,
        date_added: now.to_rfc3339(),
        created_at: now.timestamp(),
        uuid: None,
        encrypted_password: None,
        profile: None,
    };
    if let Ok(mut map) = store().quick_connect.lock() {
        prune_quick_connect(&mut map);
        map.insert(secret, entry.clone());
    }
    Json(qc_to_result(&entry)).into_response()
}

async fn quickconnect_connect(Query(query): Query<HashMap<String, String>>) -> Response {
    if let Some(r) = disabled_check() {
        return r;
    }
    let secret = query
        .get("secret")
        .or_else(|| query.get("Secret"))
        .map(|s| s.trim())
        .unwrap_or("");
    let found = store().quick_connect.lock().ok().and_then(|mut map| {
        prune_quick_connect(&mut map);
        map.get(secret).cloned()
    });
    match found {
        Some(entry) => Json(qc_to_result(&entry)).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "Message": "Unknown secret" })),
        )
            .into_response(),
    }
}

async fn quickconnect_authorize(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let code = query
        .get("code")
        .or_else(|| query.get("Code"))
        .map(|s| s.trim())
        .unwrap_or("");
    if code.is_empty() {
        return Json(false).into_response();
    }
    let approved = store()
        .quick_connect
        .lock()
        .map(|mut map| {
            prune_quick_connect(&mut map);
            if let Some(entry) = map.values_mut().find(|e| e.code == code && e.uuid.is_none()) {
                entry.uuid = Some(ctx.uuid.clone());
                entry.encrypted_password = Some(ctx.encrypted_password.clone());
                entry.profile = if ctx.profile.id.is_empty() {
                    None
                } else {
                    Some(ctx.profile.id.clone())
                };
                true
            } else {
                false
            }
        })
        .unwrap_or(false);
    Json(approved).into_response()
}

// ============================================================================
// Library, Views, Items, Shows, Search, Genres, LiveTV Routes
// ============================================================================

async fn build_views(ctx: &JfContext, engine: &AioStreams) -> Vec<Value> {
    let catalogs = filter_catalogs(engine);
    let mut views: Vec<Value> = catalogs
        .iter()
        .map(|cat| {
            let vid = view_id_for(cat);
            let cname = cat
                .name
                .clone()
                .unwrap_or_else(|| format!("{} ({})", cat.id, cat.catalog_type));
            let ctype = collection_type_for(&cat.catalog_type);
            json!({
                "Name": cname,
                "ServerId": server_id(&ctx.uuid),
                "Id": vid,
                "Type": "CollectionFolder",
                "CollectionType": ctype,
                "IsFolder": true,
                "LocationType": "Virtual",
                "ImageTags": {},
                "BackdropImageTags": [],
            })
        })
        .collect();

    views.push(json!({
        "Name": "Playlists",
        "ServerId": server_id(&ctx.uuid),
        "Id": encode_item_id("playlists", &ctx.scope_key),
        "Type": "PlaylistsFolder",
        "CollectionType": "playlists",
        "IsFolder": true,
        "LocationType": "Virtual",
        "ImageTags": {},
        "BackdropImageTags": [],
    }));
    views
}

async fn user_views(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let engine = match init_engine(&ctx).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    let views = build_views(&ctx, &engine).await;
    Json(json!({
        "Items": views,
        "TotalRecordCount": views.len(),
        "StartIndex": 0
    }))
    .into_response()
}

async fn grouping_options(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let engine = match init_engine(&ctx).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    let opts: Vec<Value> = build_views(&ctx, &engine)
        .await
        .into_iter()
        .map(|v| {
            json!({
                "Name": v["Name"],
                "Id": v["Id"],
            })
        })
        .collect();
    Json(opts).into_response()
}

async fn virtual_folders(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let engine = match init_engine(&ctx).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    let catalogs = filter_catalogs(&engine);
    let folders: Vec<Value> = catalogs
        .iter()
        .map(|cat| {
            json!({
                "Name": cat.name.clone().unwrap_or_else(|| cat.id.clone()),
                "CollectionType": collection_type_for(&cat.catalog_type),
                "ItemId": view_id_for(cat),
                "Locations": ["/virtual"],
                "PrimaryImageItemId": view_id_for(cat),
            })
        })
        .collect();
    Json(folders).into_response()
}

async fn fetch_catalog_descriptors(
    engine: &AioStreams,
    cat: &ManifestCatalog,
    extras: Option<&str>,
) -> Vec<CachedDescriptor> {
    let vid = view_id_for(cat);
    let previews = engine
        .get_catalog(&cat.catalog_type, &cat.id, extras)
        .await
        .unwrap_or_default();
    let max_items = jf_max_catalog_items();
    previews
        .iter()
        .take(max_items)
        .map(|p| descriptor_from_preview(p, Some(&vid)))
        .collect()
}

fn parse_pagination(query: &HashMap<String, String>) -> (usize, usize) {
    let start = query
        .get("StartIndex")
        .or_else(|| query.get("startIndex"))
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);
    let limit = query
        .get("Limit")
        .or_else(|| query.get("limit"))
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100)
        .clamp(1, 500);
    (start, limit)
}

async fn items_query(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (start, limit) = parse_pagination(&query);
    let parent_id = query.get("ParentId").or_else(|| query.get("parentId")).cloned();
    let include_types = query
        .get("IncludeItemTypes")
        .or_else(|| query.get("includeItemTypes"))
        .cloned()
        .unwrap_or_default();
    let search_term = query
        .get("SearchTerm")
        .or_else(|| query.get("searchTerm"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let filters = query
        .get("Filters")
        .or_else(|| query.get("filters"))
        .cloned()
        .unwrap_or_default();

    let watch = load_watch_map(&state, &ctx.scope_key).await;

    // Playlists query
    if include_types
        .split(',')
        .any(|t| t.trim().eq_ignore_ascii_case("Playlist"))
        || parent_id.as_deref() == Some(&encode_item_id("playlists", &ctx.scope_key))
    {
        let playlists = load_playlists(&state, &ctx.scope_key).await;
        let total = playlists.len();
        let slice: Vec<Value> = playlists
            .into_iter()
            .skip(start)
            .take(limit)
            .map(|pl| {
                json!({
                    "Name": pl.name,
                    "ServerId": server_id(&ctx.uuid),
                    "Id": pl.id,
                    "Type": "Playlist",
                    "MediaType": pl.media_type,
                    "IsFolder": true,
                    "ChildCount": pl.items.len(),
                    "UserData": user_data_dto(None, None, &pl.id),
                })
            })
            .collect();
        return Json(json!({
            "Items": slice,
            "TotalRecordCount": total,
            "StartIndex": start
        }))
        .into_response();
    }

    // Resume / Favorites / Played shortcuts directly from cached items
    if filters.contains("IsResumable") {
        let mut resumable = Vec::new();
        for (id, entry) in &watch {
            if entry.playback_position_ticks > 0 && !entry.played {
                if let Some(desc) = lookup_cached_item(id) {
                    resumable.push(item_dto_from_desc(&desc, &ctx, &watch));
                }
            }
        }
        let total = resumable.len();
        let page: Vec<Value> = resumable.into_iter().skip(start).take(limit).collect();
        return Json(json!({ "Items": page, "TotalRecordCount": total, "StartIndex": start }))
            .into_response();
    }

    let engine = match init_engine(&ctx).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    let catalogs = filter_catalogs(&engine);

    // Search query across searchable catalogs
    if let Some(ref term) = search_term {
        let mut matched: Vec<CachedDescriptor> = Vec::new();
        let mut seen = HashSet::new();
        for cat in catalogs.iter().take(6) {
            let extras = format!("search={}", url_encode(term));
            for d in fetch_catalog_descriptors(&engine, cat, Some(&extras)).await {
                if seen.insert(d.stremio_id.clone()) {
                    matched.push(d);
                }
            }
        }
        // Also local title filter across primary catalogs if upstream returned nothing
        if matched.is_empty() {
            let qlow = term.to_ascii_lowercase();
            for cat in catalogs.iter().take(3) {
                for d in fetch_catalog_descriptors(&engine, cat, None).await {
                    if d.name.to_ascii_lowercase().contains(&qlow) && seen.insert(d.stremio_id.clone()) {
                        matched.push(d);
                    }
                }
            }
        }
        let total = matched.len();
        let items: Vec<Value> = matched
            .into_iter()
            .skip(start)
            .take(limit)
            .map(|d| item_dto_from_desc(&d, &ctx, &watch))
            .collect();
        return Json(json!({ "Items": items, "TotalRecordCount": total, "StartIndex": start }))
            .into_response();
    }

    // Check BoxSet / Series Children if ParentId resolves to an item
    if let Some(ref pid) = parent_id {
        if let Some(cat) = catalogs.iter().find(|c| view_id_for(c) == *pid) {
            let list = fetch_catalog_descriptors(&engine, cat, None).await;
            let total = list.len();
            let items: Vec<Value> = list
                .into_iter()
                .skip(start)
                .take(limit)
                .map(|d| item_dto_from_desc(&d, &ctx, &watch))
                .collect();
            return Json(json!({ "Items": items, "TotalRecordCount": total, "StartIndex": start }))
                .into_response();
        }
    }

    // Default: aggregate from first matching catalog(s)
    let want_series = include_types.contains("Series");
    let want_movies = include_types.contains("Movie");
    let mut collected = Vec::new();
    let mut seen = HashSet::new();
    for cat in catalogs.iter().take(4) {
        if want_series && !want_movies && cat.catalog_type != "series" {
            continue;
        }
        if want_movies && !want_series && cat.catalog_type != "movie" {
            continue;
        }
        for d in fetch_catalog_descriptors(&engine, cat, None).await {
            if filters.contains("IsFavorite")
                && !watch.get(&d.item_id).map(|w| w.is_favorite).unwrap_or(false)
            {
                continue;
            }
            if seen.insert(d.item_id.clone()) {
                collected.push(d);
            }
        }
    }
    let total = collected.len();
    let items: Vec<Value> = collected
        .into_iter()
        .skip(start)
        .take(limit)
        .map(|d| item_dto_from_desc(&d, &ctx, &watch))
        .collect();
    Json(json!({ "Items": items, "TotalRecordCount": total, "StartIndex": start })).into_response()
}

async fn items_latest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (_, limit) = parse_pagination(&query);
    let parent_id = query.get("ParentId").or_else(|| query.get("parentId")).cloned();
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let engine = match init_engine(&ctx).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    let catalogs = filter_catalogs(&engine);
    let target_cat = parent_id
        .as_deref()
        .and_then(|pid| catalogs.iter().find(|c| view_id_for(c) == pid))
        .or_else(|| catalogs.first());

    let Some(cat) = target_cat else {
        return Json(json!([])).into_response();
    };
    let list = fetch_catalog_descriptors(&engine, cat, None).await;
    let out: Vec<Value> = list
        .into_iter()
        .take(limit)
        .map(|d| item_dto_from_desc(&d, &ctx, &watch))
        .collect();
    Json(out).into_response()
}

async fn items_resume(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (start, limit) = parse_pagination(&query);
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let mut resumable = Vec::new();
    for (id, entry) in &watch {
        if entry.playback_position_ticks > 0 && !entry.played {
            if let Some(d) = lookup_cached_item(id) {
                resumable.push(item_dto_from_desc(&d, &ctx, &watch));
            }
        }
    }
    let total = resumable.len();
    let items: Vec<Value> = resumable.into_iter().skip(start).take(limit).collect();
    Json(json!({ "Items": items, "TotalRecordCount": total, "StartIndex": start })).into_response()
}

async fn shows_seasons(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(series_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let Some(series_desc) = resolve_descriptor_for_id(&ctx, &series_id).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Series not found" }))).into_response();
    };
    let engine = match init_engine(&ctx).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    let Ok(meta) = engine.get_meta("series", &series_desc.stremio_id).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Series not found" }))).into_response();
    };
    let mut seasons: Vec<i64> = meta
        .videos
        .unwrap_or_default()
        .iter()
        .filter_map(|v| v.season.map(|s| s as i64))
        .collect();
    seasons.sort_unstable();
    seasons.dedup();
    let items: Vec<Value> = seasons
        .into_iter()
        .map(|s| {
            let sid = encode_item_id("season", &format!("{}|{s}", series_desc.stremio_id));
            json!({
                "Name": if s == 0 { "Specials".to_string() } else { format!("Season {s}") },
                "ServerId": server_id(&ctx.uuid),
                "Id": sid,
                "Type": "Season",
                "SeriesId": series_desc.item_id,
                "SeriesName": series_desc.name,
                "IndexNumber": s,
                "IsFolder": true,
                "LocationType": "Virtual",
            })
        })
        .collect();
    Json(json!({ "Items": items, "TotalRecordCount": items.len(), "StartIndex": 0 })).into_response()
}

async fn shows_episodes(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(series_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let Some(series_desc) = resolve_descriptor_for_id(&ctx, &series_id).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Series not found" }))).into_response();
    };
    let season_filter = query
        .get("Season")
        .or_else(|| query.get("season"))
        .and_then(|s| s.parse::<i64>().ok());
    let engine = match init_engine(&ctx).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    let Ok(meta) = engine.get_meta("series", &series_desc.stremio_id).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Series not found" }))).into_response();
    };
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let items: Vec<Value> = meta
        .videos
        .unwrap_or_default()
        .into_iter()
        .filter(|v| {
            season_filter
                .map(|sf| v.season.map(|s| s as i64) == Some(sf))
                .unwrap_or(true)
        })
        .map(|v| {
            let s_num = v.season.map(|x| x as i64).unwrap_or(1);
            let e_num = v.episode.map(|x| x as i64).unwrap_or(1);
            let ep_id = encode_item_id("ep", &v.id);
            let desc = CachedDescriptor {
                item_id: ep_id.clone(),
                stremio_id: v.id.clone(),
                media_type: "series".to_string(),
                name: v.title.or(v.name).unwrap_or_else(|| format!("Episode {e_num}")),
                overview: v.overview,
                year: series_desc.year,
                rating: series_desc.rating,
                genres: series_desc.genres.clone(),
                runtime_ms: series_desc.runtime_ms,
                poster: v.thumbnail.or_else(|| series_desc.poster.clone()),
                backdrop: series_desc.backdrop.clone(),
                logo: series_desc.logo.clone(),
                series_id: Some(series_desc.item_id.clone()),
                series_name: Some(series_desc.name.clone()),
                season_number: Some(s_num),
                episode_number: Some(e_num),
                parent_id: Some(encode_item_id("season", &format!("{}|{s_num}", series_desc.stremio_id))),
                is_live: false,
            };
            cache_item(desc.clone());
            item_dto_from_desc(&desc, &ctx, &watch)
        })
        .collect();
    Json(json!({ "Items": items, "TotalRecordCount": items.len(), "StartIndex": 0 })).into_response()
}

async fn item_detail(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    if item_id == encode_item_id("playlists", &ctx.scope_key) {
        return Json(json!({
            "Name": "Playlists",
            "ServerId": server_id(&ctx.uuid),
            "Id": item_id,
            "Type": "PlaylistsFolder",
            "CollectionType": "playlists",
            "IsFolder": true,
        }))
        .into_response();
    }
    let Some(mut desc) = resolve_descriptor_for_id(&ctx, &item_id).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Item not found" }))).into_response();
    };
    // Enrich with meta if not yet enriched
    if desc.overview.is_none() {
        if let Ok(engine) = init_engine(&ctx).await {
            if let Ok(meta) = engine.get_meta(&desc.media_type, desc.stremio_id.split(':').next().unwrap_or(&desc.stremio_id)).await {
                let enriched = descriptor_from_meta(&meta, Some(desc.item_id.clone()));
                if enriched.overview.is_some() {
                    desc.overview = enriched.overview;
                }
                if desc.runtime_ms.is_none() {
                    desc.runtime_ms = enriched.runtime_ms;
                }
                cache_item(desc.clone());
            }
        }
    }
    let mut dto = item_dto_from_desc(&desc, &ctx, &watch);
    if jf_resolve_on_open() == "always" {
        if let Ok(memo) = resolve_streams_memo(&ctx, &desc).await {
            let sources = build_media_sources(&ctx, &headers, &desc, &memo.streams, memo.runtime_ms, "");
            if let Some(obj) = dto.as_object_mut() {
                obj.insert("MediaSources".to_string(), Value::Array(sources));
            }
        }
    }
    Json(dto).into_response()
}

fn episode_descriptor_from_video(sdesc: &CachedDescriptor, v: MetaVideo) -> CachedDescriptor {
    let s_num = v.season.map(|x| x as i64).unwrap_or(1);
    let e_num = v.episode.map(|x| x as i64).unwrap_or(1);
    let ep_id = encode_item_id("ep", &v.id);
    CachedDescriptor {
        item_id: ep_id,
        stremio_id: v.id,
        media_type: "series".to_string(),
        name: v.title.or(v.name).unwrap_or_else(|| format!("Episode {e_num}")),
        overview: v.overview,
        year: sdesc.year,
        rating: sdesc.rating,
        genres: sdesc.genres.clone(),
        runtime_ms: sdesc.runtime_ms,
        poster: v.thumbnail.or_else(|| sdesc.poster.clone()),
        backdrop: sdesc.backdrop.clone(),
        logo: sdesc.logo.clone(),
        series_id: Some(sdesc.item_id.clone()),
        series_name: Some(sdesc.name.clone()),
        season_number: Some(s_num),
        episode_number: Some(e_num),
        parent_id: None,
        is_live: false,
    }
}

async fn shows_next_up(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (start, limit) = parse_pagination(&query);
    let series_filter = query.get("SeriesId").or_else(|| query.get("seriesId")).cloned();
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let mut series_ids: HashSet<String> = HashSet::new();
    for (id, w) in &watch {
        if w.played || w.playback_position_ticks > 0 {
            if let Some(d) = lookup_cached_item(id) {
                let sid = d.series_id.unwrap_or_else(|| {
                    if d.media_type == "series" {
                        d.item_id.clone()
                    } else {
                        String::new()
                    }
                });
                if !sid.is_empty() && series_filter.as_deref().is_none_or(|f| f == sid) {
                    series_ids.insert(sid);
                }
            }
        }
    }
    if let Some(ref sf) = series_filter {
        series_ids.insert(sf.clone());
    }
    let Ok(engine) = init_engine(&ctx).await else {
        return Json(json!({ "Items": [], "TotalRecordCount": 0, "StartIndex": start })).into_response();
    };
    let now_rfc = Utc::now().to_rfc3339();
    let mut candidates = Vec::new();
    for sid in series_ids.into_iter().take(12) {
        let Some(sdesc) = resolve_descriptor_for_id(&ctx, &sid).await else {
            continue;
        };
        let Ok(meta) = engine.get_meta("series", &sdesc.stremio_id).await else {
            continue;
        };
        let mut videos = meta.videos.unwrap_or_default();
        videos.sort_by_key(|v| (v.season.unwrap_or(0), v.episode.unwrap_or(0)));
        if let Some(next_v) = videos.into_iter().find(|v| {
            let epid = encode_item_id("ep", &v.id);
            let is_done = watch.get(&epid).map(|w| w.played).unwrap_or(false);
            let aired = v.released.as_deref().is_none_or(|r| r <= now_rfc.as_str());
            !is_done && aired && v.season.unwrap_or(1) > 0
        }) {
            let desc = episode_descriptor_from_video(&sdesc, next_v);
            cache_item(desc.clone());
            candidates.push(item_dto_from_desc(&desc, &ctx, &watch));
        }
    }
    let total = candidates.len();
    let items: Vec<Value> = candidates.into_iter().skip(start).take(limit).collect();
    Json(json!({ "Items": items, "TotalRecordCount": total, "StartIndex": start })).into_response()
}

async fn shows_upcoming(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (start, limit) = parse_pagination(&query);
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let Ok(engine) = init_engine(&ctx).await else {
        return Json(json!({ "Items": [], "TotalRecordCount": 0, "StartIndex": start })).into_response();
    };
    let days = env_u64_default("JELLYFIN_UPCOMING_DAYS", 90).min(365) as i64;
    let now_rfc = Utc::now().to_rfc3339();
    let max_rfc = (Utc::now() + chrono::Duration::days(days)).to_rfc3339();
    let mut series_ids: HashSet<String> = HashSet::new();
    for id in watch.keys() {
        if let Some(d) = lookup_cached_item(id) {
            if let Some(sid) = d.series_id {
                series_ids.insert(sid);
            } else if d.media_type == "series" {
                series_ids.insert(d.item_id);
            }
        }
    }
    let mut items = Vec::new();
    for sid in series_ids.into_iter().take(10) {
        let Some(sdesc) = resolve_descriptor_for_id(&ctx, &sid).await else {
            continue;
        };
        if let Ok(meta) = engine.get_meta("series", &sdesc.stremio_id).await {
            for v in meta.videos.unwrap_or_default() {
                if let Some(ref rel) = v.released {
                    if rel.as_str() > now_rfc.as_str() && rel.as_str() <= max_rfc.as_str() {
                        let desc = episode_descriptor_from_video(&sdesc, v);
                        cache_item(desc.clone());
                        items.push(item_dto_from_desc(&desc, &ctx, &watch));
                    }
                }
            }
        }
    }
    let total = items.len();
    let page: Vec<Value> = items.into_iter().skip(start).take(limit).collect();
    Json(json!({ "Items": page, "TotalRecordCount": total, "StartIndex": start })).into_response()
}

async fn item_similar(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (_, limit) = parse_pagination(&query);
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let target = resolve_descriptor_for_id(&ctx, &item_id).await;
    let target_genre = target.as_ref().and_then(|d| d.genres.first().cloned());
    let target_type = target.as_ref().map(|d| d.media_type.clone()).unwrap_or_else(|| "movie".to_string());
    let Ok(engine) = init_engine(&ctx).await else {
        return Json(json!({ "Items": [], "TotalRecordCount": 0, "StartIndex": 0 })).into_response();
    };
    let extras = target_genre.as_ref().map(|g| format!("genre={}", url_encode(g)));
    let mut out = Vec::new();
    for cat in filter_catalogs(&engine).iter().filter(|c| c.catalog_type == target_type).take(2) {
        for d in fetch_catalog_descriptors(&engine, cat, extras.as_deref()).await {
            if d.item_id != item_id {
                out.push(item_dto_from_desc(&d, &ctx, &watch));
            }
            if out.len() >= limit {
                break;
            }
        }
    }
    let total = out.len();
    Json(json!({ "Items": out, "TotalRecordCount": total, "StartIndex": 0 })).into_response()
}

async fn movies_recommendations(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let Ok(engine) = init_engine(&ctx).await else {
        return Json(json!([])).into_response();
    };
    let mut movie_items = Vec::new();
    for cat in filter_catalogs(&engine).iter().filter(|c| c.catalog_type == "movie").take(2) {
        for d in fetch_catalog_descriptors(&engine, cat, None).await.into_iter().take(8) {
            movie_items.push(item_dto_from_desc(&d, &ctx, &watch));
        }
    }
    if movie_items.is_empty() {
        return Json(json!([])).into_response();
    }
    Json(json!([{
        "CategoryId": "popular",
        "RecommendationType": "SimilarToRecentlyPlayed",
        "Items": movie_items,
    }]))
    .into_response()
}

async fn genre_items(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(name): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let (start, limit) = parse_pagination(&query);
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let Ok(engine) = init_engine(&ctx).await else {
        return Json(json!({ "Items": [], "TotalRecordCount": 0, "StartIndex": start })).into_response();
    };
    let extras = format!("genre={}", url_encode(&name));
    let mut out = Vec::new();
    for cat in filter_catalogs(&engine).iter().take(4) {
        for d in fetch_catalog_descriptors(&engine, cat, Some(&extras)).await {
            out.push(item_dto_from_desc(&d, &ctx, &watch));
        }
    }
    let total = out.len();
    let page: Vec<Value> = out.into_iter().skip(start).take(limit).collect();
    Json(json!({ "Items": page, "TotalRecordCount": total, "StartIndex": start })).into_response()
}

async fn livetv_programs_recommended(
    state: State<AppState>,
    headers: HeaderMap,
    query: Query<HashMap<String, String>>,
    uri: OriginalUri,
) -> Response {
    livetv_channels(state, headers, query, uri).await
}

async fn search_hints(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let term = query
        .get("searchTerm")
        .or_else(|| query.get("SearchTerm"))
        .map(|s| s.trim())
        .unwrap_or("");
    if term.is_empty() {
        return Json(json!({ "SearchHints": [], "TotalRecordCount": 0 })).into_response();
    }
    let engine = match init_engine(&ctx).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    let catalogs = filter_catalogs(&engine);
    let mut hints = Vec::new();
    let mut seen = HashSet::new();
    for cat in catalogs.iter().take(4) {
        let extras = format!("search={}", url_encode(term));
        for d in fetch_catalog_descriptors(&engine, cat, Some(&extras)).await {
            if seen.insert(d.item_id.clone()) {
                hints.push(json!({
                    "ItemId": d.item_id,
                    "Id": d.item_id,
                    "Name": d.name,
                    "ProductionYear": d.year,
                    "Type": if d.media_type == "series" { "Series" } else { "Movie" },
                    "IsFolder": d.media_type == "series",
                    "PrimaryImageTag": d.poster.as_ref().map(|p| get_simple_text_hash(p)[..16].to_string()),
                }));
            }
        }
    }
    let total = hints.len();
    Json(json!({ "SearchHints": hints, "TotalRecordCount": total })).into_response()
}

async fn genres_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    if let Err(r) = resolve_context_required(&state, &headers, &query, uri.path()).await {
        return r;
    }
    let default_genres = [
        "Action", "Adventure", "Animation", "Comedy", "Crime", "Documentary",
        "Drama", "Family", "Fantasy", "History", "Horror", "Mystery",
        "Romance", "Sci-Fi", "Thriller", "War",
    ];
    let items: Vec<Value> = default_genres
        .iter()
        .map(|g| {
            json!({
                "Name": g,
                "Id": encode_item_id("genre", g),
                "Type": "Genre",
                "IsFolder": true
            })
        })
        .collect();
    Json(json!({ "Items": items, "TotalRecordCount": items.len(), "StartIndex": 0 })).into_response()
}

async fn items_filters() -> impl IntoResponse {
    Json(json!({
        "Genres": [],
        "Tags": [],
        "OfficialRatings": [],
        "Years": []
    }))
}

async fn items_counts(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let count = store()
        .items
        .lock()
        .map(|m| m.len())
        .unwrap_or(0);
    let _ = ctx;
    Json(json!({
        "MovieCount": count,
        "SeriesCount": 0,
        "EpisodeCount": 0,
        "ArtistCount": 0,
        "ProgramCount": 0,
        "TrailerCount": 0,
        "SongCount": 0,
        "AlbumCount": 0,
        "MusicVideoCount": 0,
        "BoxSetCount": 0,
        "BookCount": 0,
        "ItemCount": count,
    }))
    .into_response()
}

// ============================================================================
// LiveTV Routes
// ============================================================================

async fn livetv_info() -> impl IntoResponse {
    Json(json!({
        "Services": [],
        "IsEnabled": true,
    }))
}

async fn livetv_guide_info() -> impl IntoResponse {
    let now = Utc::now().to_rfc3339();
    Json(json!({
        "StartDate": now,
        "EndDate": now,
    }))
}

async fn livetv_channels(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let engine = match init_engine(&ctx).await {
        Ok(e) => e,
        Err(r) => return r,
    };
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let catalogs = filter_catalogs(&engine);
    let mut items = Vec::new();
    for cat in catalogs.iter().filter(|c| c.catalog_type == "tv" || c.catalog_type == "channel") {
        for d in fetch_catalog_descriptors(&engine, cat, None).await {
            items.push(item_dto_from_desc(&d, &ctx, &watch));
        }
    }
    Json(json!({ "Items": items, "TotalRecordCount": items.len(), "StartIndex": 0 })).into_response()
}

async fn livetv_programs() -> Response {
    StatusCode::METHOD_NOT_ALLOWED.into_response()
}

// ============================================================================
// Playback, Streaming, Subtitles, MediaSegments & Images
// ============================================================================

async fn playback_info(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let Some(desc) = resolve_descriptor_for_id(&ctx, &item_id).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Item not found" }))).into_response();
    };
    let memo = match resolve_streams_memo(&ctx, &desc).await {
        Ok(m) => m,
        Err(r) => return r,
    };
    let (tok_opt, _) = extract_auth_header(&headers, &query);
    let token_q = tok_opt
        .as_deref()
        .map(|t| format!("?api_key={}", url_encode(t)))
        .unwrap_or_default();
    let sources = build_media_sources(&ctx, &headers, &desc, &memo.streams, memo.runtime_ms, &token_q);
    let psid = get_simple_text_hash(&format!("{}:{item_id}", ctx.user_id))[..24].to_string();
    Json(json!({
        "MediaSources": sources,
        "PlaySessionId": psid,
    }))
    .into_response()
}

async fn choose_file(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let Some(desc) = resolve_descriptor_for_id(&ctx, &item_id).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Item not found" }))).into_response();
    };
    let _ = resolve_streams_memo(&ctx, &desc).await;
    Json(json!({ "Index": 0 })).into_response()
}

async fn video_dispatch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path((item_id, target)): Path<(String, String)>,
) -> Response {
    if target.ends_with(".m3u8") {
        return (
            StatusCode::NOT_IMPLEMENTED,
            Json(json!({ "Message": "Direct play only — HLS transcoding is not supported" })),
        )
            .into_response();
    }
    let Some(ctx) = resolve_context_optional(&state, &headers, &query, uri.path()).await else {
        return (StatusCode::UNAUTHORIZED, Json(json!({ "Message": "Authentication required" }))).into_response();
    };
    let Some(desc) = resolve_descriptor_for_id(&ctx, &item_id).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Item not found" }))).into_response();
    };
    let memo = match resolve_streams_memo(&ctx, &desc).await {
        Ok(m) => m,
        Err(r) => return r,
    };
    let msid = query
        .get("MediaSourceId")
        .or_else(|| query.get("mediaSourceId"))
        .map(String::as_str)
        .unwrap_or("");
    let idx = msid
        .rsplit('_')
        .next()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);
    let picked = memo.streams.get(idx).or_else(|| memo.streams.first());
    let Some(stream) = picked else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "No playable stream" }))).into_response();
    };
    let Some(target_url) = stream.url.as_ref().or(stream.external_url.as_ref()) else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "No playable stream" }))).into_response();
    };
    Redirect::temporary(target_url).into_response()
}

async fn item_download(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    video_dispatch(
        State(state),
        headers,
        Query(query),
        OriginalUri(uri),
        Path((item_id, "stream".to_string())),
    )
    .await
}

async fn subtitle_stream(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path((item_id, msid, index_str, _file)): Path<(String, String, String, String)>,
) -> Response {
    let Some(ctx) = resolve_context_optional(&state, &headers, &query, uri.path()).await else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let Some(desc) = resolve_descriptor_for_id(&ctx, &item_id).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Ok(memo) = resolve_streams_memo(&ctx, &desc).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let src_idx = msid
        .rsplit('_')
        .next()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);
    let sub_idx = index_str.parse::<usize>().unwrap_or(0);
    let sub_url = memo
        .streams
        .get(src_idx)
        .and_then(|s| s.subtitles.as_ref())
        .and_then(|subs| {
            subs.get(sub_idx.saturating_sub(2))
                .or_else(|| subs.get(sub_idx))
                .or_else(|| subs.first())
        })
        .map(|s| s.url.clone());

    let Some(url) = sub_url else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match state.http.get(&url).send().await {
        Ok(resp) if resp.status().is_success() => {
            let ct = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .cloned()
                .unwrap_or_else(|| HeaderValue::from_static("text/plain; charset=utf-8"));
            let body = resp.bytes().await.unwrap_or_default();
            ([(header::CONTENT_TYPE, ct)], body).into_response()
        }
        _ => StatusCode::BAD_GATEWAY.into_response(),
    }
}

async fn subtitle_stream_with_start(
    state: State<AppState>,
    headers: HeaderMap,
    query: Query<HashMap<String, String>>,
    uri: OriginalUri,
    Path((item_id, msid, index_str, _start, file)): Path<(String, String, String, String, String)>,
) -> Response {
    subtitle_stream(state, headers, query, uri, Path((item_id, msid, index_str, file))).await
}

fn segs_timeout_secs() -> u64 {
    env_u64_default("JELLYFIN_SEGMENTS_TIMEOUT", 5).clamp(1, 30)
}

fn segs_ttl_secs() -> i64 {
    env_u64_default("JELLYFIN_SEGMENTS_TTL", 7 * 24 * 3600) as i64
}

fn segs_negative_ttl_secs() -> i64 {
    env_u64_default("JELLYFIN_SEGMENTS_NEGATIVE_TTL", 24 * 3600) as i64
}

async fn query_introdb(
    http: &reqwest::Client,
    imdb: &str,
    season: Option<i64>,
    episode: Option<i64>,
    timeout_s: u64,
) -> Vec<(String, f64, f64)> {
    if !imdb.starts_with("tt") {
        return Vec::new();
    }
    let url = if let (Some(s), Some(e)) = (season, episode) {
        format!("https://api.introdb.app/segments?imdb_id={imdb}&season={s}&episode={e}")
    } else {
        format!("https://api.introdb.app/segments?imdb_id={imdb}")
    };
    let mut out = Vec::new();
    if let Ok(resp) = http.get(&url).timeout(std::time::Duration::from_secs(timeout_s)).send().await {
        if let Ok(data) = resp.json::<Value>().await {
            for (k, jf) in [("intro", "Intro"), ("recap", "Recap"), ("outro", "Outro")] {
                if let Some(seg) = data.get(k).and_then(|v| v.as_object()) {
                    let s = seg.get("start_ms").and_then(|v| v.as_f64()).unwrap_or(0.0);
                    let e = seg.get("end_ms").and_then(|v| v.as_f64()).unwrap_or(0.0);
                    if e > s {
                        out.push((jf.to_string(), s, e));
                    }
                }
            }
        }
    }
    out
}

async fn query_aniskip(
    http: &reqwest::Client,
    mal_id: Option<u64>,
    episode: Option<i64>,
    runtime_ms: Option<f64>,
    timeout_s: u64,
) -> Vec<(String, f64, f64)> {
    let (Some(mal), Some(ep)) = (mal_id, episode) else {
        return Vec::new();
    };
    let ep_len = runtime_ms.map(|ms| (ms / 1000.0).round() as u64).unwrap_or(0);
    let url = format!(
        "https://api.aniskip.com/v2/skip-times/{mal}/{ep}?types=op&types=ed&types=recap&types=mixed-op&types=mixed-ed&episodeLength={ep_len}"
    );
    let mut out = Vec::new();
    if let Ok(resp) = http.get(&url).timeout(std::time::Duration::from_secs(timeout_s)).send().await {
        if let Ok(data) = resp.json::<Value>().await {
            for row in data.get("results").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
                let stype = row.get("skipType").and_then(|v| v.as_str()).unwrap_or("");
                let jf = match stype {
                    "op" | "mixed-op" => "Intro",
                    "ed" | "mixed-ed" => "Outro",
                    "recap" => "Recap",
                    _ => continue,
                };
                if let Some(iv) = row.get("interval").and_then(|v| v.as_object()) {
                    let s = iv.get("startTime").and_then(|v| v.as_f64()).unwrap_or(0.0) * 1000.0;
                    let e = iv.get("endTime").and_then(|v| v.as_f64()).unwrap_or(0.0) * 1000.0;
                    if e > s && !out.iter().any(|(t, _, _)| t == jf) {
                        out.push((jf.to_string(), s, e));
                    }
                }
            }
        }
    }
    out
}

async fn query_animeskip(
    http: &reqwest::Client,
    anilist_id: Option<u64>,
    episode: Option<i64>,
    timeout_s: u64,
) -> Vec<(String, f64, f64)> {
    let client_id = env_str("JELLYFIN_SEGMENTS_ANIME_SKIP_CLIENT_ID", "");
    let (Some(aid), Some(ep)) = (anilist_id, episode) else {
        return Vec::new();
    };
    if client_id.is_empty() {
        return Vec::new();
    }
    let q_show = "query($id: String!) { findShowsByExternalId(service: ANILIST, serviceId: $id) { id } }";
    let Ok(r1) = http
        .post("https://api.anime-skip.com/graphql")
        .header("X-Client-ID", &client_id)
        .json(&json!({ "query": q_show, "variables": { "id": aid.to_string() } }))
        .timeout(std::time::Duration::from_secs(timeout_s))
        .send()
        .await
    else {
        return Vec::new();
    };
    let Ok(d1) = r1.json::<Value>().await else {
        return Vec::new();
    };
    let Some(show_id) = d1["data"]["findShowsByExternalId"][0]["id"].as_str().map(str::to_string) else {
        return Vec::new();
    };
    let q_eps = "query($id: ID!) { findEpisodesByShowId(showId: $id) { number baseDuration timestamps { at type { name } } } }";
    let Ok(r2) = http
        .post("https://api.anime-skip.com/graphql")
        .header("X-Client-ID", &client_id)
        .json(&json!({ "query": q_eps, "variables": { "id": show_id } }))
        .timeout(std::time::Duration::from_secs(timeout_s))
        .send()
        .await
    else {
        return Vec::new();
    };
    let Ok(d2) = r2.json::<Value>().await else {
        return Vec::new();
    };
    let ep_str = ep.to_string();
    let mut out = Vec::new();
    for eobj in d2["data"]["findEpisodesByShowId"].as_array().cloned().unwrap_or_default() {
        if eobj.get("number").and_then(|v| v.as_str()) != Some(ep_str.as_str()) {
            continue;
        }
        let base_dur_ms = eobj.get("baseDuration").and_then(|v| v.as_f64()).unwrap_or(1440.0) * 1000.0;
        let ts_arr = eobj.get("timestamps").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        for (idx, ts) in ts_arr.iter().enumerate() {
            let tname = ts["type"]["name"].as_str().unwrap_or("").to_ascii_lowercase();
            let jf = match tname.as_str() {
                "intro" | "new intro" | "mixed intro" => "Intro",
                "recap" => "Recap",
                "credits" | "new credits" | "mixed credits" => "Outro",
                _ => continue,
            };
            let start_ms = ts.get("at").and_then(|v| v.as_f64()).unwrap_or(0.0) * 1000.0;
            let end_ms = ts_arr
                .get(idx + 1)
                .and_then(|n| n.get("at"))
                .and_then(|v| v.as_f64())
                .map(|x| x * 1000.0)
                .unwrap_or(base_dur_ms);
            if end_ms > start_ms {
                out.push((jf.to_string(), start_ms, end_ms));
            }
        }
        break;
    }
    out
}

async fn query_pmdb(
    http: &reqwest::Client,
    api_key: &str,
    tmdb_id: Option<u64>,
    desc: &CachedDescriptor,
    timeout_s: u64,
) -> Vec<(String, f64, f64)> {
    let Some(tid) = tmdb_id else {
        return Vec::new();
    };
    if api_key.is_empty() {
        return Vec::new();
    }
    let is_movie = desc.media_type == "movie" && desc.episode_number.is_none();
    let mtype = if is_movie { "movie" } else { "tv" };
    let mut url = format!("https://publicmetadb.com/api/external/skips?tmdb_id={tid}&media_type={mtype}");
    if let (Some(s), Some(e)) = (desc.season_number, desc.episode_number) {
        url.push_str(&format!("&season={s}&episode={e}"));
    }
    let mut out = Vec::new();
    if let Ok(resp) = http
        .get(&url)
        .bearer_auth(api_key)
        .timeout(std::time::Duration::from_secs(timeout_s))
        .send()
        .await
    {
        if let Ok(data) = resp.json::<Value>().await {
            if let Some(row) = data.get("items").and_then(|v| v.as_array()).and_then(|a| a.first()) {
                if let (Some(s), Some(e)) = (row["intro_start_ms"].as_f64(), row["intro_end_ms"].as_f64()) {
                    if e > s {
                        out.push(("Intro".to_string(), s, e));
                    }
                }
                if let (Some(s), Some(e)) = (row["credits_start_ms"].as_f64(), row["credits_end_ms"].as_f64()) {
                    if e > s {
                        out.push(("Outro".to_string(), s, e));
                    }
                }
            }
        }
    }
    out
}

async fn media_segments(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let empty = json!({ "Items": [], "TotalRecordCount": 0, "StartIndex": 0 });
    if !jf_segments_enabled() {
        return Json(empty).into_response();
    }
    let Some(ctx) = resolve_context_optional(&state, &headers, &query, uri.path()).await else {
        return Json(empty).into_response();
    };
    if ctx
        .user_data
        .extra
        .get("jellyfin")
        .and_then(|j| j.get("segments"))
        .and_then(|v| v.as_bool())
        == Some(false)
    {
        return Json(empty).into_response();
    }
    let now = Utc::now().timestamp();
    if let Ok(cache) = store().segments_cache.lock() {
        if let Some((exp, cached_items)) = cache.get(&item_id) {
            if *exp > now {
                return Json(json!({ "Items": cached_items, "TotalRecordCount": cached_items.len(), "StartIndex": 0 })).into_response();
            }
        }
    }

    let Some(desc) = resolve_descriptor_for_id(&ctx, &item_id).await else {
        return Json(empty).into_response();
    };
    let parsed_id = IdParser::parse(&desc.stremio_id, &desc.media_type);
    let meta_svc = MetadataService::new(
        state.http.clone(),
        None,
        ctx.user_data.tmdb_api_key.clone(),
        ctx.user_data.tmdb_access_token.clone(),
    );
    let anime_entry = if let Some(ref pid) = parsed_id {
        meta_svc.lookup_anime_entry(pid.id_type, &pid.value).await
    } else {
        None
    };

    let base_imdb = parsed_id
        .as_ref()
        .filter(|p| p.id_type == IdType::ImdbId)
        .map(|p| p.value.as_str())
        .or_else(|| {
            anime_entry.as_ref().and_then(|a| a.imdb_id.as_deref())
        })
        .unwrap_or("");
    let tmdb_id = parsed_id
        .as_ref()
        .filter(|p| p.id_type == IdType::ThemoviedbId)
        .and_then(|p| p.value.parse::<u64>().ok())
        .or_else(|| anime_entry.as_ref().and_then(|a| a.themoviedb_id));
    let mal_id = parsed_id
        .as_ref()
        .filter(|p| p.id_type == IdType::MalId)
        .and_then(|p| p.value.parse::<u64>().ok())
        .or_else(|| anime_entry.as_ref().and_then(|a| a.mal_id));
    let anilist_id = parsed_id
        .as_ref()
        .filter(|p| p.id_type == IdType::AnilistId)
        .and_then(|p| p.value.parse::<u64>().ok())
        .or_else(|| anime_entry.as_ref().and_then(|a| a.anilist_id));

    let pmdb_key = ctx
        .user_data
        .extra
        .get("pmdbApiKey")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| env_str("JELLYFIN_SEGMENTS_PMDB_API_KEY", ""));
    let timeout_s = segs_timeout_secs();

    let (r_intro, r_aniskip, r_animeskip, r_pmdb) = tokio::join!(
        query_introdb(&state.http, base_imdb, desc.season_number, desc.episode_number, timeout_s),
        query_aniskip(&state.http, mal_id, desc.episode_number, desc.runtime_ms, timeout_s),
        query_animeskip(&state.http, anilist_id, desc.episode_number, timeout_s),
        query_pmdb(&state.http, &pmdb_key, tmdb_id, &desc, timeout_s)
    );

    let mut merged_types: HashMap<String, (f64, f64)> = HashMap::new();
    for src in [r_intro, r_aniskip, r_animeskip, r_pmdb] {
        for (jf_type, s, e) in src {
            merged_types.entry(jf_type).or_insert((s, e));
        }
    }
    let items: Vec<Value> = merged_types
        .into_iter()
        .map(|(jf_type, (start_ms, end_ms))| {
            json!({
                "Id": encode_item_id("seg", &format!("{item_id}|{jf_type}")),
                "ItemId": item_id,
                "Type": jf_type,
                "StartTicks": (start_ms as i64) * TICKS_PER_MS,
                "EndTicks": (end_ms as i64) * TICKS_PER_MS,
            })
        })
        .collect();

    let ttl = if items.is_empty() {
        segs_negative_ttl_secs()
    } else {
        segs_ttl_secs()
    };
    if let Ok(mut cache) = store().segments_cache.lock() {
        if cache.len() > 10_000 {
            cache.clear();
        }
        cache.insert(item_id, (now + ttl, items.clone()));
    }
    Json(json!({ "Items": items, "TotalRecordCount": items.len(), "StartIndex": 0 })).into_response()
}

async fn item_images_list(Path(item_id): Path<String>) -> Response {
    let Some(desc) = lookup_cached_item(&item_id) else {
        return Json(json!([])).into_response();
    };
    let mut out = Vec::new();
    if desc.poster.is_some() {
        out.push(json!({ "ImageType": "Primary", "ImageIndex": 0 }));
    }
    if desc.backdrop.is_some() {
        out.push(json!({ "ImageType": "Backdrop", "ImageIndex": 0 }));
    }
    if desc.logo.is_some() {
        out.push(json!({ "ImageType": "Logo", "ImageIndex": 0 }));
    }
    Json(out).into_response()
}

async fn serve_image_url(state: &AppState, url: String) -> Response {
    if jf_image_delivery() == "relay" {
        if let Ok(resp) = state.http.get(&url).send().await {
            if resp.status().is_success() {
                let ct = resp
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .cloned()
                    .unwrap_or_else(|| HeaderValue::from_static("image/jpeg"));
                let body = resp.bytes().await.unwrap_or_default();
                return ([(header::CONTENT_TYPE, ct)], body).into_response();
            }
        }
    }
    Redirect::temporary(&url).into_response()
}

async fn item_image_get(
    State(state): State<AppState>,
    Path((item_id, image_type)): Path<(String, String)>,
) -> Response {
    let Some(desc) = lookup_cached_item(&item_id) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let url = match image_type.to_ascii_lowercase().as_str() {
        "backdrop" => desc.backdrop.or(desc.poster),
        "logo" => desc.logo,
        _ => desc.poster.or(desc.backdrop),
    };
    match url {
        Some(u) => serve_image_url(&state, u).await,
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn item_image_get_idx(
    state: State<AppState>,
    Path((item_id, image_type, _idx)): Path<(String, String, String)>,
) -> Response {
    item_image_get(state, Path((item_id, image_type))).await
}

// ============================================================================
// Playstate, Playlists, SyncPlay & WebSocket
// ============================================================================

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct PlaystateBody {
    #[serde(alias = "itemId")]
    item_id: Option<String>,
    #[serde(alias = "positionTicks")]
    position_ticks: Option<i64>,
    #[serde(alias = "isPaused")]
    is_paused: Option<bool>,
}

fn scrobble_media_from_desc(desc: &CachedDescriptor, pos_ticks: i64) -> ScrobbleMedia {
    let parsed = IdParser::parse(&desc.stremio_id, &desc.media_type);
    let imdb_id = parsed
        .as_ref()
        .filter(|p| p.id_type == IdType::ImdbId)
        .map(|p| p.value.clone());
    let tmdb_id = parsed
        .as_ref()
        .filter(|p| p.id_type == IdType::ThemoviedbId)
        .and_then(|p| p.value.parse::<u64>().ok());
    let anilist_id = parsed
        .as_ref()
        .filter(|p| p.id_type == IdType::AnilistId)
        .and_then(|p| p.value.parse::<u64>().ok());
    let mal_id = parsed
        .as_ref()
        .filter(|p| p.id_type == IdType::MalId)
        .and_then(|p| p.value.parse::<u64>().ok());
    let progress_pct = desc
        .runtime_ms
        .filter(|&ms| ms > 0.0)
        .map(|ms| ((pos_ticks as f64 / (ms * TICKS_PER_MS as f64)) * 100.0).clamp(0.0, 100.0))
        .unwrap_or(0.0);
    ScrobbleMedia {
        imdb_id,
        tmdb_id,
        anilist_id,
        mal_id,
        is_episode: desc.episode_number.is_some() || desc.media_type == "series",
        season: desc.season_number,
        episode: desc.episode_number,
        title: desc.name.clone(),
        progress_pct,
    }
}

fn spawn_tracker_scrobble(
    state: &AppState,
    ctx: &JfContext,
    item_id: &str,
    pos_ticks: i64,
    action: ScrobbleAction,
) {
    let sinks = tracker_sinks_for_user(&ctx.user_data);
    if sinks.is_empty() {
        return;
    }
    let Some(desc) = lookup_cached_item(item_id) else {
        return;
    };
    let media = scrobble_media_from_desc(&desc, pos_ticks);
    let http = state.http.clone();
    tokio::spawn(async move {
        dispatch_scrobble(&http, &sinks, action, &media).await;
    });
}

async fn playing_start(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    body: Option<Json<PlaystateBody>>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let body = body.map(|b| b.0).unwrap_or_default();
    let item_id = body.item_id.or_else(|| query.get("ItemId").cloned());
    let pos = body.position_ticks.unwrap_or(0);
    if let Ok(mut map) = store().sessions.lock() {
        let sid = get_simple_text_hash(&format!("{}:{}", ctx.user_id, ctx.client.device_id))[..24].to_string();
        if let Some(s) = map.get_mut(&sid) {
            s.now_playing_id = item_id.clone();
            s.position_ticks = pos;
            s.is_paused = body.is_paused.unwrap_or(false);
        }
    }
    if let Some(ref iid) = item_id {
        spawn_tracker_scrobble(&state, &ctx, iid, pos, ScrobbleAction::Start);
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn playing_progress(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    body: Option<Json<PlaystateBody>>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let body = body.map(|b| b.0).unwrap_or_default();
    let pos = body.position_ticks.unwrap_or(0);
    if let Some(item_id) = body.item_id.or_else(|| query.get("ItemId").cloned()) {
        let mut watch = load_watch_map(&state, &ctx.scope_key).await;
        let entry = watch.entry(item_id.clone()).or_default();
        entry.playback_position_ticks = pos;
        entry.last_played_date = Some(Utc::now().to_rfc3339());
        let dto = user_data_dto(Some(entry), None, &item_id);
        save_watch_map(&state, &ctx.scope_key, &watch).await;
        push_ws_scope(
            &ctx.scope_key,
            "UserDataChanged",
            json!({ "UserId": ctx.user_id, "UserDataList": [dto] }),
        );
        if body.is_paused == Some(true) {
            spawn_tracker_scrobble(&state, &ctx, &item_id, pos, ScrobbleAction::Pause);
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn playing_stopped(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    body: Option<Json<PlaystateBody>>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let body = body.map(|b| b.0).unwrap_or_default();
    if let Ok(mut map) = store().sessions.lock() {
        let sid = get_simple_text_hash(&format!("{}:{}", ctx.user_id, ctx.client.device_id))[..24].to_string();
        if let Some(s) = map.get_mut(&sid) {
            s.now_playing_id = None;
            s.is_paused = false;
        }
    }
    if let Some(item_id) = body.item_id.or_else(|| query.get("ItemId").cloned()) {
        let mut watch = load_watch_map(&state, &ctx.scope_key).await;
        let entry = watch.entry(item_id.clone()).or_default();
        if let Some(pos) = body.position_ticks {
            entry.playback_position_ticks = pos;
        }
        entry.last_played_date = Some(Utc::now().to_rfc3339());
        let dto = user_data_dto(Some(entry), None, &item_id);
        save_watch_map(&state, &ctx.scope_key, &watch).await;
        push_ws_scope(
            &ctx.scope_key,
            "UserDataChanged",
            json!({ "UserId": ctx.user_id, "UserDataList": [dto] }),
        );
        spawn_tracker_scrobble(
            &state,
            &ctx,
            &item_id,
            body.position_ticks.unwrap_or(0),
            ScrobbleAction::Stop,
        );
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn toggle_played(
    state: &AppState,
    ctx: &JfContext,
    item_id: &str,
    mark_played: bool,
) -> Response {
    let mut watch = load_watch_map(state, &ctx.scope_key).await;
    let entry = watch.entry(item_id.to_string()).or_default();
    entry.played = mark_played;
    if mark_played {
        entry.play_count += 1;
        entry.playback_position_ticks = 0;
        entry.last_played_date = Some(Utc::now().to_rfc3339());
    }
    let dto = user_data_dto(Some(entry), None, item_id);
    save_watch_map(state, &ctx.scope_key, &watch).await;
    push_ws_scope(
        &ctx.scope_key,
        "UserDataChanged",
        json!({ "UserId": ctx.user_id, "UserDataList": [dto.clone()] }),
    );
    let sinks = tracker_sinks_for_user(&ctx.user_data);
    if !sinks.is_empty() {
        if let Some(desc) = lookup_cached_item(item_id) {
            let media = scrobble_media_from_desc(&desc, 0);
            let http = state.http.clone();
            tokio::spawn(async move {
                dispatch_watched(&http, &sinks, &media, mark_played).await;
            });
        }
    }
    Json(dto).into_response()
}

async fn toggle_favorite(
    state: &AppState,
    ctx: &JfContext,
    item_id: &str,
    is_fav: bool,
) -> Response {
    let mut watch = load_watch_map(state, &ctx.scope_key).await;
    let entry = watch.entry(item_id.to_string()).or_default();
    entry.is_favorite = is_fav;
    let dto = user_data_dto(Some(entry), None, item_id);
    save_watch_map(state, &ctx.scope_key, &watch).await;
    push_ws_scope(
        &ctx.scope_key,
        "UserDataChanged",
        json!({ "UserId": ctx.user_id, "UserDataList": [dto.clone()] }),
    );
    Json(dto).into_response()
}

async fn mark_played_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    toggle_played(&state, &ctx, &item_id, true).await
}

async fn unmark_played_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    toggle_played(&state, &ctx, &item_id, false).await
}

async fn mark_played_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path((_uid, item_id)): Path<(String, String)>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    toggle_played(&state, &ctx, &item_id, true).await
}

async fn unmark_played_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path((_uid, item_id)): Path<(String, String)>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    toggle_played(&state, &ctx, &item_id, false).await
}

async fn mark_fav_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    toggle_favorite(&state, &ctx, &item_id, true).await
}

async fn unmark_fav_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    toggle_favorite(&state, &ctx, &item_id, false).await
}

async fn mark_fav_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path((_uid, item_id)): Path<(String, String)>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    toggle_favorite(&state, &ctx, &item_id, true).await
}

async fn unmark_fav_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path((_uid, item_id)): Path<(String, String)>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    toggle_favorite(&state, &ctx, &item_id, false).await
}

async fn get_user_data_root(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    Json(user_data_dto(watch.get(&item_id), None, &item_id)).into_response()
}

async fn get_user_data_user(
    state: State<AppState>,
    headers: HeaderMap,
    query: Query<HashMap<String, String>>,
    uri: OriginalUri,
    Path((_uid, item_id)): Path<(String, String)>,
) -> Response {
    get_user_data_root(state, headers, query, uri, Path(item_id)).await
}

async fn set_rating_user(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path((_uid, item_id)): Path<(String, String)>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let rating = query.get("Rating").or_else(|| query.get("rating")).and_then(|s| s.parse::<f64>().ok());
    let mut watch = load_watch_map(&state, &ctx.scope_key).await;
    let entry = watch.entry(item_id.clone()).or_default();
    if let Some(r) = rating {
        entry.rating = Some(r);
        let sinks = tracker_sinks_for_user(&ctx.user_data);
        if !sinks.is_empty() {
            if let Some(desc) = lookup_cached_item(&item_id) {
                let media = scrobble_media_from_desc(&desc, 0);
                let http = state.http.clone();
                let r_u8 = r.round().clamp(1.0, 10.0) as u8;
                tokio::spawn(async move {
                    dispatch_rating(&http, &sinks, &media, r_u8).await;
                });
            }
        }
    }
    let dto = user_data_dto(Some(entry), None, &item_id);
    save_watch_map(&state, &ctx.scope_key, &watch).await;
    Json(dto).into_response()
}

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct CreatePlaylistBody {
    #[serde(alias = "name")]
    name: Option<String>,
    #[serde(default, alias = "ids")]
    ids: Vec<String>,
    #[serde(alias = "mediaType")]
    media_type: Option<String>,
}

async fn playlist_create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Json(body): Json<CreatePlaylistBody>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let name = body
        .name
        .or_else(|| query.get("Name").cloned())
        .unwrap_or_default()
        .trim()
        .to_string();
    if name.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "Message": "A playlist needs a name" }))).into_response();
    }
    let pid = encode_item_id("playlist", &generate_uuid());
    let rec = PlaylistRecord {
        id: pid.clone(),
        name,
        media_type: body.media_type.unwrap_or_else(|| "Video".to_string()),
        items: body.ids,
        created_at: Utc::now().to_rfc3339(),
    };
    let mut lists = load_playlists(&state, &ctx.scope_key).await;
    lists.push(rec);
    save_playlists(&state, &ctx.scope_key, &lists).await;
    Json(json!({ "Id": pid })).into_response()
}

async fn playlist_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(pid): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let lists = load_playlists(&state, &ctx.scope_key).await;
    let Some(pl) = lists.into_iter().find(|p| p.id == pid) else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Playlist not found" }))).into_response();
    };
    Json(json!({
        "OpenAccess": false,
        "Shares": [],
        "ItemIds": pl.items,
    }))
    .into_response()
}

async fn playlist_update(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(pid): Path<String>,
    Json(body): Json<CreatePlaylistBody>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let mut lists = load_playlists(&state, &ctx.scope_key).await;
    let Some(pl) = lists.iter_mut().find(|p| p.id == pid) else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Playlist not found" }))).into_response();
    };
    if let Some(n) = body.name.filter(|s| !s.trim().is_empty()) {
        pl.name = n;
    }
    if !body.ids.is_empty() {
        pl.items = body.ids;
    }
    save_playlists(&state, &ctx.scope_key, &lists).await;
    StatusCode::NO_CONTENT.into_response()
}

async fn playlist_items_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(pid): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let lists = load_playlists(&state, &ctx.scope_key).await;
    let Some(pl) = lists.into_iter().find(|p| p.id == pid) else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Playlist not found" }))).into_response();
    };
    let watch = load_watch_map(&state, &ctx.scope_key).await;
    let items: Vec<Value> = pl
        .items
        .iter()
        .filter_map(|id| lookup_cached_item(id).map(|d| item_dto_from_desc(&d, &ctx, &watch)))
        .collect();
    Json(json!({ "Items": items, "TotalRecordCount": items.len(), "StartIndex": 0 })).into_response()
}

async fn playlist_items_add(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(pid): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let ids_raw = query.get("ids").or_else(|| query.get("Ids")).cloned().unwrap_or_default();
    let add_ids: Vec<String> = ids_raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    let mut lists = load_playlists(&state, &ctx.scope_key).await;
    let Some(pl) = lists.iter_mut().find(|p| p.id == pid) else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Playlist not found" }))).into_response();
    };
    for id in add_ids {
        if !pl.items.contains(&id) {
            pl.items.push(id);
        }
    }
    save_playlists(&state, &ctx.scope_key, &lists).await;
    StatusCode::NO_CONTENT.into_response()
}

async fn playlist_items_delete(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(pid): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let entry_ids: HashSet<String> = query
        .get("entryIds")
        .or_else(|| query.get("EntryIds"))
        .map(|s| s.split(',').map(|x| x.trim().to_string()).collect())
        .unwrap_or_default();
    let mut lists = load_playlists(&state, &ctx.scope_key).await;
    let Some(pl) = lists.iter_mut().find(|p| p.id == pid) else {
        return (StatusCode::NOT_FOUND, Json(json!({ "Message": "Playlist not found" }))).into_response();
    };
    pl.items.retain(|id| !entry_ids.contains(id));
    save_playlists(&state, &ctx.scope_key, &lists).await;
    StatusCode::NO_CONTENT.into_response()
}

async fn item_delete_one(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(item_id): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let mut lists = load_playlists(&state, &ctx.scope_key).await;
    let before = lists.len();
    lists.retain(|p| p.id != item_id);
    if lists.len() != before {
        save_playlists(&state, &ctx.scope_key, &lists).await;
        return StatusCode::NO_CONTENT.into_response();
    }
    (StatusCode::NOT_FOUND, Json(json!({ "Message": "Item not found" }))).into_response()
}

// ============================================================================
// SyncPlay Routes
// ============================================================================

fn group_info_dto(entry: &SyncPlayGroupEntry) -> Value {
    let participants: Vec<String> = entry
        .group
        .members
        .values()
        .map(|m| m.name.clone())
        .collect();
    json!({
        "GroupId": entry.id,
        "GroupName": entry.name,
        "State": format!("{:?}", entry.group.state),
        "Participants": participants,
        "PlayingItemId": entry.group.playing_item().map(|p| p.item_ref.clone()),
        "LastUpdatedAt": Utc::now().to_rfc3339(),
    })
}

fn emit_syncplay_events(entry: &SyncPlayGroupEntry, events: Vec<GroupEvent>) {
    let member_ids: Vec<String> = entry.group.members.keys().cloned().collect();
    for ev in events {
        let (msg_type, data) = match ev {
            GroupEvent::Command(cmd) => (
                "SyncPlayCommand",
                json!({
                    "GroupId": entry.id,
                    "PlaylistItemId": cmd.playlist_item_id,
                    "When": Utc::now().to_rfc3339(),
                    "PositionTicks": (cmd.position_ms as i64) * TICKS_PER_MS,
                    "Command": format!("{:?}", cmd.command),
                    "EmittedAt": Utc::now().to_rfc3339(),
                }),
            ),
            GroupEvent::Queue(snap) => (
                "SyncPlayGroupUpdate",
                json!({
                    "GroupId": entry.id,
                    "Type": "PlayQueue",
                    "Data": {
                        "Reason": snap.reason,
                        "PlayingItemIndex": snap.playing_index,
                        "StartPositionTicks": (snap.start_position_ms as i64) * TICKS_PER_MS,
                        "IsPlaying": snap.is_playing,
                        "Playlist": snap.playlist.iter().map(|i| json!({
                            "ItemId": i.item_ref,
                            "PlaylistItemId": i.playlist_item_id,
                        })).collect::<Vec<_>>(),
                    }
                }),
            ),
            GroupEvent::State { state, reason } => (
                "SyncPlayGroupUpdate",
                json!({
                    "GroupId": entry.id,
                    "Type": "StateUpdate",
                    "Data": {
                        "State": format!("{state:?}"),
                        "Reason": reason,
                    }
                }),
            ),
        };
        for member in &member_ids {
            if let Some((u, d)) = member.split_once('|') {
                push_ws_client(u, d, msg_type, data.clone());
            }
        }
    }
}

async fn syncplay_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let groups: Vec<Value> = store()
        .sync_groups
        .lock()
        .map(|m| {
            m.values()
                .filter(|g| g.scope_key == ctx.scope_key)
                .map(group_info_dto)
                .collect()
        })
        .unwrap_or_default();
    Json(groups).into_response()
}

async fn syncplay_new(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    body: Option<Json<Value>>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let gid = generate_uuid().replace('-', "");
    let name = body
        .as_ref()
        .and_then(|b| b.0.get("GroupName").and_then(|v| v.as_str()))
        .map(String::from)
        .unwrap_or_else(|| format!("{}'s Group", ctx.profile.name));
    let member_id = format!("{}|{}", ctx.user_id, ctx.client.device_id);
    let made = {
        let Ok(mut map) = store().sync_groups.lock() else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        if map.len() >= MAX_SYNCPLAY_GROUPS {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "Message": "Too many groups on this server" })),
            )
                .into_response();
        }
        let mut group = SyncGroup::new();
        group.add_member(member_id, ctx.profile.name.clone());
        let entry = SyncPlayGroupEntry {
            id: gid.clone(),
            name,
            scope_key: ctx.scope_key.clone(),
            group,
        };
        map.insert(gid, entry.clone());
        entry
    };
    for member in &made.group.members {
        if let Some((u, d)) = member.0.split_once('|') {
            push_ws_client(
                u,
                d,
                "SyncPlayGroupUpdate",
                json!({
                    "GroupId": made.id,
                    "Type": "GroupJoined",
                    "Data": group_info_dto(&made),
                }),
            );
        }
    }
    Json(group_info_dto(&made)).into_response()
}

async fn syncplay_join(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Json(body): Json<Value>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let gid = body.get("GroupId").and_then(|v| v.as_str()).unwrap_or("");
    let member_id = format!("{}|{}", ctx.user_id, ctx.client.device_id);
    let entry_opt = store().sync_groups.lock().ok().and_then(|mut map| {
        let entry = map.get_mut(gid)?;
        entry.group.add_member(member_id, ctx.profile.name.clone());
        Some(entry.clone())
    });
    if let Some(entry) = entry_opt {
        for mid in entry.group.members.keys() {
            if let Some((u, d)) = mid.split_once('|') {
                push_ws_client(
                    u,
                    d,
                    "SyncPlayGroupUpdate",
                    json!({
                        "GroupId": entry.id,
                        "Type": "UserJoined",
                        "Data": { "UserId": ctx.user_id, "UserName": ctx.profile.name },
                    }),
                );
            }
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn syncplay_leave(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let member_id = format!("{}|{}", ctx.user_id, ctx.client.device_id);
    if let Ok(mut map) = store().sync_groups.lock() {
        let mut empty_ids = Vec::new();
        for (gid, entry) in map.iter_mut() {
            if entry.group.members.remove(&member_id).is_some() && entry.group.members.is_empty() {
                empty_ids.push(gid.clone());
            }
        }
        for gid in empty_ids {
            map.remove(&gid);
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn syncplay_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(target): Path<String>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let found = store().sync_groups.lock().ok().and_then(|m| {
        m.get(&target)
            .filter(|g| g.scope_key == ctx.scope_key)
            .cloned()
    });
    match found {
        Some(g) => Json(group_info_dto(&g)).into_response(),
        None => (StatusCode::NOT_FOUND, Json(json!({ "Message": "Group not found" }))).into_response(),
    }
}

async fn syncplay_action(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
    Path(target): Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    let payload = body.map(|b| b.0).unwrap_or_else(|| json!({}));
    let member_id = format!("{}|{}", ctx.user_id, ctx.client.device_id);
    let pos_ms = payload
        .get("PositionTicks")
        .and_then(|v| v.as_i64())
        .map(|t| (t.max(0) / TICKS_PER_MS) as u64)
        .unwrap_or(0);
    let pl_id = payload
        .get("PlaylistItemId")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let now_ms = Utc::now().timestamp_millis() as f64;
    if target == "Ping" {
        let ping_ms = payload.get("Ping").and_then(|v| v.as_u64()).unwrap_or(0);
        if let Ok(mut map) = store().sync_groups.lock() {
            if let Some(entry) = map
                .values_mut()
                .find(|g| g.scope_key == ctx.scope_key && g.group.members.contains_key(&member_id))
            {
                entry.group.set_member_ping(&member_id, ping_ms);
            }
        }
        return StatusCode::NO_CONTENT.into_response();
    }

    let req = match target.as_str() {
        "Play" | "Unpause" => GroupRequest::Unpause,
        "Pause" => GroupRequest::Pause,
        "Seek" => GroupRequest::Seek {
            position_ms: pos_ms as f64,
        },
        "Stop" => GroupRequest::Stop,
        "Buffering" => GroupRequest::Buffer {
            when: now_ms,
            is_playing: payload
                .get("IsPlaying")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            position_ms: pos_ms as f64,
            playlist_item_id: pl_id,
        },
        "Ready" => GroupRequest::Ready {
            when: now_ms,
            is_playing: payload
                .get("IsPlaying")
                .and_then(|v| v.as_bool())
                .unwrap_or(true),
            position_ms: pos_ms as f64,
            playlist_item_id: pl_id,
        },
        "SetNewQueue" => {
            let items = payload
                .get("PlayingQueue")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| {
                            v.as_str().map(|s| QueueItemInput {
                                item_ref: s.to_string(),
                                runtime_ms: 0.0,
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            GroupRequest::Play {
                items,
                index: payload
                    .get("PlayingItemPosition")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    .max(0) as usize,
                start_ms: payload
                    .get("StartPositionTicks")
                    .and_then(|v| v.as_i64())
                    .map(|t| (t.max(0) / TICKS_PER_MS) as f64)
                    .unwrap_or(0.0),
            }
        }
        "SetPlaylistItem" => GroupRequest::SetPlaylistItem { playlist_item_id: pl_id },
        "NextItem" => GroupRequest::NextItem { playlist_item_id: pl_id },
        "PreviousItem" => GroupRequest::PreviousItem { playlist_item_id: pl_id },
        "RemoveFromPlaylist" => GroupRequest::RemoveFromPlaylist {
            playlist_item_ids: payload
                .get("PlaylistItemIds")
                .and_then(|v| v.as_array())
                .map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect())
                .unwrap_or_default(),
            clear_playlist: payload.get("ClearPlaylist").and_then(|v| v.as_bool()).unwrap_or(false),
            clear_playing_item: payload.get("ClearPlayingItem").and_then(|v| v.as_bool()).unwrap_or(false),
        },
        "MovePlaylistItem" => GroupRequest::MovePlaylistItem {
            playlist_item_id: pl_id,
            new_index: payload.get("NewIndex").and_then(|v| v.as_i64()).unwrap_or(0) as usize,
        },
        "SetRepeatMode" => {
            let mode = match payload.get("Mode").and_then(|v| v.as_str()).unwrap_or("") {
                "RepeatAll" => RepeatMode::RepeatAll,
                "RepeatOne" => RepeatMode::RepeatOne,
                _ => RepeatMode::RepeatNone,
            };
            GroupRequest::SetRepeatMode { mode }
        }
        "SetShuffleMode" => {
            let mode = match payload.get("Mode").and_then(|v| v.as_str()).unwrap_or("") {
                "Shuffle" => ShuffleMode::Shuffle,
                _ => ShuffleMode::Sorted,
            };
            GroupRequest::SetShuffleMode { mode }
        }
        "SetIgnoreWait" => GroupRequest::IgnoreWait {
            ignore_wait: payload
                .get("IgnoreWait")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
        },
        _ => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "Message": "Unknown SyncPlay request" })),
            )
                .into_response();
        }
    };

    let result = store().sync_groups.lock().ok().and_then(|mut map| {
        let entry = map
            .values_mut()
            .find(|g| g.scope_key == ctx.scope_key && g.group.members.contains_key(&member_id))?;
        let events = entry.group.handle(&member_id, req);
        Some((entry.clone(), events))
    });
    if let Some((entry, events)) = result {
        emit_syncplay_events(&entry, events);
    }
    StatusCode::NO_CONTENT.into_response()
}

// ============================================================================
// Jellyfin /socket WebSocket
// ============================================================================

async fn jellyfin_ws(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let ctx = match resolve_context_required(&state, &headers, &query, uri.path()).await {
        Ok(c) => c,
        Err(r) => return r,
    };
    ws.on_upgrade(move |socket| handle_jellyfin_socket(socket, ctx))
}

async fn handle_jellyfin_socket(mut socket: WebSocket, ctx: JfContext) {
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let client_key = format!("{}|{}", ctx.user_id, ctx.client.device_id);

    if let Ok(mut map) = store().scope_sockets.lock() {
        map.entry(ctx.scope_key.clone())
            .or_default()
            .push((ctx.user_id.clone(), tx.clone()));
    }
    if let Ok(mut map) = store().client_sockets.lock() {
        map.entry(client_key.clone()).or_default().push(tx);
    }

    let keepalive = json!({
        "MessageType": "ForceKeepAlive",
        "Data": KEEPALIVE_SECONDS,
    })
    .to_string();
    let _ = socket.send(Message::Text(keepalive.into())).await;

    let mut ticker = tokio::time::interval(std::time::Duration::from_secs(
        (KEEPALIVE_SECONDS as u64 / 2).max(5),
    ));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let frame = json!({
                    "MessageType": "ForceKeepAlive",
                    "Data": KEEPALIVE_SECONDS,
                }).to_string();
                if socket.send(Message::Text(frame.into())).await.is_err() {
                    break;
                }
            }
            msg = rx.recv() => {
                match msg {
                    Some(text) => {
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Text(_))) => {
                        // KeepAlive / SessionsStart acknowledged
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = socket.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }

    if let Ok(mut map) = store().client_sockets.lock() {
        if let Some(list) = map.get_mut(&client_key) {
            list.retain(|s| !s.is_closed());
            if list.is_empty() {
                map.remove(&client_key);
            }
        }
    }
    if let Ok(mut map) = store().scope_sockets.lock() {
        if let Some(list) = map.get_mut(&ctx.scope_key) {
            list.retain(|(_, s)| !s.is_closed());
            if list.is_empty() {
                map.remove(&ctx.scope_key);
            }
        }
    }
}

// ============================================================================
// Stubs & Empty Surfaces Expected by Stock Jellyfin Clients
// ============================================================================

async fn empty_list_handler() -> impl IntoResponse {
    Json(json!({ "Items": [], "TotalRecordCount": 0, "StartIndex": 0 }))
}

async fn empty_array_handler() -> impl IntoResponse {
    Json(json!([]))
}

async fn empty_theme_media(Path(item_id): Path<String>) -> impl IntoResponse {
    let empty = json!({ "Items": [], "TotalRecordCount": 0, "StartIndex": 0, "OwnerId": item_id });
    Json(json!({
        "ThemeVideosResult": empty,
        "ThemeSongsResult": empty,
        "SoundtrackSongsResult": empty,
    }))
}

async fn empty_theme_single(Path(item_id): Path<String>) -> impl IntoResponse {
    Json(json!({ "Items": [], "TotalRecordCount": 0, "StartIndex": 0, "OwnerId": item_id }))
}

async fn notifications_summary() -> impl IntoResponse {
    Json(json!({ "UnreadCount": 0, "MaxUnreadNotificationLevel": "Normal" }))
}

async fn notifications_list() -> impl IntoResponse {
    Json(json!({ "Notifications": [], "TotalRecordCount": 0 }))
}

async fn bitrate_test(Query(query): Query<HashMap<String, String>>) -> impl IntoResponse {
    let size = query
        .get("Size")
        .or_else(|| query.get("size"))
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(102_400)
        .min(10 * 1024 * 1024);
    ([(header::CONTENT_TYPE, "application/octet-stream")], vec![0u8; size])
}

// ============================================================================
// Management API Router (/api/v1/jellyfin/*)
// ============================================================================

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PendingQuery {
    code: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApproveBody {
    code: Option<String>,
    profile: Option<String>,
    pin: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApiKeyTokenBody {
    id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WebTokenBody {
    pin: Option<String>,
}

pub fn api_router() -> Router<AppState> {
    Router::new()
        .route("/info", get(api_info))
        .route("/quickconnect/pending", get(api_qc_pending))
        .route("/quickconnect/approve", post(api_qc_approve))
        .route("/api-keys/token", post(api_keys_token))
        .route("/web/token", post(api_web_token))
}

async fn api_info(headers: HeaderMap) -> impl IntoResponse {
    let origin = request_origin(&headers);
    let server_url = GLOBAL_CONFIG
        .jellyfin_url
        .clone()
        .unwrap_or_else(|| format!("{origin}/jellyfin"));
    ApiResponse::ok(json!({
        "enabled": GLOBAL_CONFIG.jellyfin_enabled,
        "serverUrl": server_url,
        "version": jf_version(),
        "maxVersions": jf_max_versions(),
        "resolveOnOpen": jf_resolve_on_open(),
    }))
}

async fn require_api_config_creds(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(String, String, UserData), ServerError> {
    let creds = parse_basic_auth(headers).or(resolve_config_credentials(state, headers, false).await?);
    let Some((uuid, pw)) = creds else {
        return Err(ServerError(ApiError::new(ErrorCode::Unauthorized)));
    };
    state.db.verify_user(&uuid, &pw).await?;
    let ud = state.db.get_user(&uuid, &pw).await?;
    Ok((uuid, pw, ud))
}

async fn api_qc_pending(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<PendingQuery>,
) -> Result<Response, ServerError> {
    if !GLOBAL_CONFIG.jellyfin_enabled {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Jellyfin API is disabled",
        )));
    }
    let _ = require_api_config_creds(&state, &headers).await?;
    let code = q.code.as_deref().unwrap_or("").trim();
    if code.len() != 6 || !code.chars().all(|c| c.is_ascii_digit()) {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "Quick Connect codes are six digits",
        )));
    }
    let found = store().quick_connect.lock().ok().and_then(|mut map| {
        prune_quick_connect(&mut map);
        map.values()
            .find(|e| e.code == code && e.uuid.is_none())
            .cloned()
    });
    match found {
        Some(entry) => Ok(ApiResponse::ok(json!({
            "device": {
                "name": entry.device_name,
                "app": entry.app_name,
                "version": entry.app_version,
            },
            "requestedAt": entry.date_added,
        }))
        .into_response()),
        None => Ok((
            StatusCode::NOT_FOUND,
            Json(json!({
                "success": false,
                "detail": "Unknown, expired or already approved code",
            })),
        )
            .into_response()),
    }
}

async fn api_qc_approve(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApproveBody>,
) -> Result<Response, ServerError> {
    if !GLOBAL_CONFIG.jellyfin_enabled {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Jellyfin API is disabled",
        )));
    }
    let code = body.code.as_deref().unwrap_or("").trim();
    if code.len() != 6 || !code.chars().all(|c| c.is_ascii_digit()) {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "Quick Connect codes are six digits",
        )));
    }
    let (uuid, pw, ud) = require_api_config_creds(&state, &headers).await?;
    let prof_id = body.profile.as_deref().unwrap_or("");
    let Some(profile) = find_profile(&uuid, &ud, prof_id) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "Unknown profile",
        )));
    };
    if let Some(ref lock) = profile.lock {
        if !lock.is_empty() && body.pin.as_deref().unwrap_or("") != lock {
            return Err(ServerError(ApiError::with_message(
                ErrorCode::Unauthorized,
                "Wrong PIN for this profile",
            )));
        }
    }
    let enc = encrypt_string(&pw, None)?;
    let approved = store().quick_connect.lock().ok().and_then(|mut map| {
        prune_quick_connect(&mut map);
        if let Some(entry) = map.values_mut().find(|e| e.code == code && e.uuid.is_none()) {
            entry.uuid = Some(uuid.clone());
            entry.encrypted_password = Some(enc);
            entry.profile = body.profile.clone();
            Some(entry.clone())
        } else {
            None
        }
    });
    match approved {
        Some(entry) => Ok(ApiResponse::ok(json!({
            "approved": true,
            "device": {
                "name": entry.device_name,
                "app": entry.app_name,
                "version": entry.app_version,
            },
        }))
        .into_response()),
        None => Ok((
            StatusCode::NOT_FOUND,
            Json(json!({
                "success": false,
                "detail": "Unknown, expired or already approved code",
            })),
        )
            .into_response()),
    }
}

async fn api_keys_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ApiKeyTokenBody>,
) -> Result<Response, ServerError> {
    if !GLOBAL_CONFIG.jellyfin_enabled {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Jellyfin API is disabled",
        )));
    }
    let key_id = body.id.as_deref().unwrap_or("").trim();
    if key_id.is_empty() {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::MissingRequiredFields,
            "A key id is required",
        )));
    }
    let (uuid, pw, ud) = require_api_config_creds(&state, &headers).await?;
    let saved = ud
        .extra
        .get("jellyfin")
        .and_then(|j| j.get("apiKeys"))
        .and_then(|k| k.as_array())
        .map(|arr| {
            arr.iter()
                .any(|item| item.get("id").and_then(|v| v.as_str()) == Some(key_id))
        })
        .unwrap_or(false);
    if !saved {
        return Ok((
            StatusCode::NOT_FOUND,
            Json(json!({
                "success": false,
                "detail": "Save your configuration to activate this key",
            })),
        )
            .into_response());
    }
    let enc = encrypt_string(&pw, None)?;
    let token = mint_token(&TokenPayload {
        u: uuid,
        p: enc,
        prof: None,
        a: Some(key_id.to_string()),
        c: PRODUCT_NAME.to_string(),
        d: key_id.to_string(),
        dn: "API Key".to_string(),
        v: AIOSTREAMS_VERSION.to_string(),
        iat: Utc::now().timestamp(),
    });
    Ok(ApiResponse::ok(json!({ "token": token })).into_response())
}

async fn api_web_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<WebTokenBody>,
) -> Result<Response, ServerError> {
    if !GLOBAL_CONFIG.jellyfin_enabled {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "Jellyfin API is disabled",
        )));
    }
    let (uuid, pw, ud) = require_api_config_creds(&state, &headers).await?;
    let owner = profiles_of(&uuid, &ud)
        .into_iter()
        .next()
        .ok_or_else(|| ServerError(ApiError::new(ErrorCode::Unauthorized)))?;
    if let Some(ref lock) = owner.lock {
        if !lock.is_empty() {
            let supplied = body.pin.as_deref().unwrap_or("");
            if supplied.is_empty() {
                return Ok(ApiResponse::ok(json!({
                    "needsPin": true,
                    "User": user_dto(&uuid, &ud, &owner),
                    "avatar": owner.avatar,
                    "branding": {
                        "name": ud.addon_name,
                        "logo": ud.addon_logo,
                    }
                }))
                .into_response());
            }
            if supplied != lock {
                return Err(ServerError(ApiError::with_message(
                    ErrorCode::Unauthorized,
                    "Wrong PIN for this profile",
                )));
            }
        }
    }
    let enc = encrypt_string(&pw, None)?;
    let ctx = JfContext {
        uuid: uuid.clone(),
        encrypted_password: enc,
        user_data: ud.clone(),
        profile: owner.clone(),
        is_api_key: false,
        client: JfClientInfo {
            name: "AIOStreams Web".to_string(),
            device: "Browser".to_string(),
            device_id: "web".to_string(),
            version: AIOSTREAMS_VERSION.to_string(),
        },
        user_id: user_id_for(&uuid, &owner.id),
        scope_key: format!("{uuid}|{}", owner.id),
        mount_prefix: "/jellyfin".to_string(),
    };
    Ok(ApiResponse::ok(auth_result_json(&ctx)).into_response())
}

// ============================================================================
// Virtual Jellyfin Server Router (/jellyfin/*)
// ============================================================================

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", get(root_info))
        .route("/web", get(web_index))
        .route("/web/index.html", get(web_index))
        .route("/web/manifest.json", get(web_manifest))
        // WebSocket
        .route("/socket", get(jellyfin_ws))
        // System / Branding / Localization / DisplayPreferences / Startup
        .route("/System/Info/Public", get(system_info_public))
        .route("/System/Info", get(system_info))
        .route("/System/Ping", get(system_ping).post(system_ping))
        .route("/System/Endpoint", get(system_endpoint))
        .route("/System/Configuration", get(system_configuration))
        .route("/Branding/Configuration", get(branding_configuration))
        .route("/Branding/Css", get(branding_css))
        .route("/Branding/Css.css", get(branding_css))
        .route("/Branding/Splashscreen", get(|| async { StatusCode::NOT_FOUND }))
        .route("/Images/General/{name}/{type}", get(|| async { StatusCode::NOT_FOUND }))
        .route("/Localization/Cultures", get(localization_cultures))
        .route("/Localization/Countries", get(localization_countries))
        .route("/Localization/Options", get(localization_options))
        .route("/Localization/ParentalRatings", get(localization_parental_ratings))
        .route(
            "/DisplayPreferences/{id}",
            get(get_display_preferences).post(post_display_preferences),
        )
        .route("/Startup/{*rest}", get(|| async { Json(json!({})) }).post(|| async { StatusCode::NO_CONTENT }))
        // Users / Auth / Sessions / Devices
        .route("/Users/Public", get(users_public))
        .route("/Users", get(users_list))
        .route("/Users/Me", get(users_me))
        .route("/Users/AuthenticateByName", post(users_authenticate_by_name))
        .route("/Users/AuthenticateWithQuickConnect", post(users_authenticate_quick_connect))
        .route("/Users/Configuration", post(users_config_post))
        .route("/Users/Password", post(no_content_authed))
        .route("/Users/{userId}", get(users_by_id))
        .route(
            "/Users/{userId}/Configuration",
            get(users_config_get).post(users_config_post),
        )
        .route("/Users/{userId}/Password", post(no_content_authed))
        .route("/Users/{userId}/Policy", post(no_content_authed))
        .route("/Users/{userId}/EasyPassword", post(no_content_authed))
        .route("/Sessions", get(sessions_list))
        .route("/Sessions/Viewing", post(no_content_authed))
        .route("/Sessions/Logout", post(no_content_authed))
        .route("/Sessions/{sessionId}/{*rest}", get(no_content_authed).post(no_content_authed).delete(no_content_authed))
        .route("/Devices", get(devices_list))
        .route("/Devices/Info", get(devices_info))
        .route("/Devices/Options", get(devices_options_get).post(no_content_authed))
        // QuickConnect
        .route("/QuickConnect/Enabled", get(quickconnect_enabled).post(quickconnect_enabled))
        .route("/QuickConnect/Initiate", get(quickconnect_initiate).post(quickconnect_initiate))
        .route("/QuickConnect/Connect", get(quickconnect_connect))
        .route("/QuickConnect/Authorize", post(quickconnect_authorize))
        // Library / Views / Items / Shows / Search / Genres / LiveTV
        .route("/UserViews", get(user_views))
        .route("/Users/{userId}/Views", get(user_views))
        .route("/UserViews/GroupingOptions", get(grouping_options))
        .route("/Users/{userId}/GroupingOptions", get(grouping_options))
        .route("/Library/MediaFolders", get(user_views))
        .route("/Library/VirtualFolders", get(virtual_folders))
        .route("/Library/Refresh", post(|| async { StatusCode::NO_CONTENT }))
        .route("/Items", get(items_query))
        .route("/Users/{userId}/Items", get(items_query))
        .route("/Items/Latest", get(items_latest))
        .route("/Users/{userId}/Items/Latest", get(items_latest))
        .route("/UserItems/Resume", get(items_resume))
        .route("/Users/{userId}/Items/Resume", get(items_resume))
        .route("/Shows/NextUp", get(shows_next_up))
        .route("/Shows/Upcoming", get(shows_upcoming))
        .route("/Shows/{itemId}/Seasons", get(shows_seasons))
        .route("/Shows/{itemId}/Episodes", get(shows_episodes))
        .route("/Items/Filters", get(items_filters))
        .route("/Items/Filters2", get(items_filters))
        .route("/Items/Counts", get(items_counts))
        .route("/Items/{itemId}", get(item_detail).delete(item_delete_one))
        .route("/Users/{userId}/Items/{itemId}", get(item_detail))
        .route("/Items/{itemId}/Ancestors", get(empty_array_handler))
        .route("/Items/{itemId}/Similar", get(item_similar))
        .route("/Movies/{itemId}/Similar", get(item_similar))
        .route("/Shows/{itemId}/Similar", get(item_similar))
        .route("/Movies/Recommendations", get(movies_recommendations))
        .route("/Search/Hints", get(search_hints))
        .route("/Genres", get(genres_list))
        .route("/Genres/{name}", get(genre_items))
        .route("/Persons", get(empty_list_handler))
        .route("/Persons/{name}", get(|| async { StatusCode::NOT_FOUND }))
        .route("/LiveTv/Info", get(livetv_info))
        .route("/LiveTv/GuideInfo", get(livetv_guide_info))
        .route("/LiveTv/Channels", get(livetv_channels))
        .route("/LiveTv/Channels/{itemId}", get(item_detail))
        .route("/LiveTv/Programs", get(livetv_programs).post(livetv_programs))
        .route("/LiveTv/Programs/Recommended", get(livetv_programs_recommended))
        .route("/LiveTv/Programs/{itemId}", get(item_detail))
        // Playback / Streams / Subtitles / MediaSegments / Images
        .route("/Items/{itemId}/PlaybackInfo", get(playback_info).post(playback_info))
        .route("/Items/{itemId}/MediaSources", get(playback_info))
        .route("/Items/{itemId}/ChooseFile", post(choose_file))
        .route("/Items/{itemId}/Download", get(item_download).head(item_download))
        .route("/Items/{itemId}/File", get(item_download).head(item_download))
        .route("/Videos/{itemId}/{target}", get(video_dispatch).head(video_dispatch))
        .route("/Videos/{itemId}/hls/{*rest}", get(|| async { StatusCode::NOT_IMPLEMENTED }))
        .route("/Videos/{itemId}/hls1/{*rest}", get(|| async { StatusCode::NOT_IMPLEMENTED }))
        .route(
            "/Videos/{itemId}/{target}/Subtitles/{index}/{start}",
            get(subtitle_stream),
        )
        .route(
            "/Videos/{itemId}/{target}/Subtitles/{index}/{start}/{streamFile}",
            get(subtitle_stream_with_start),
        )
        .route("/MediaSegments/{itemId}", get(media_segments))
        .route("/Items/{itemId}/Images", get(item_images_list))
        .route("/Items/{itemId}/Images/{imageType}", get(item_image_get).head(item_image_get))
        .route(
            "/Items/{itemId}/Images/{imageType}/{index}",
            get(item_image_get_idx).head(item_image_get_idx),
        )
        .route("/Users/{userId}/Images/{imageType}", get(|| async { StatusCode::NOT_FOUND }))
        .route("/Users/{userId}/Images/{imageType}/{index}", get(|| async { StatusCode::NOT_FOUND }))
        .route("/Persons/{name}/Images/{imageType}", get(|| async { StatusCode::NOT_FOUND }))
        .route("/Persons/{name}/Images/{imageType}/{index}", get(|| async { StatusCode::NOT_FOUND }))
        // Playstate / Favorites / Rating / UserData
        .route("/Sessions/Playing", post(playing_start))
        .route("/Sessions/Playing/Progress", post(playing_progress))
        .route("/Sessions/Playing/Stopped", post(playing_stopped))
        .route("/Sessions/Playing/Ping", post(no_content_authed))
        .route("/PlayingItems/{itemId}", post(playing_start).delete(playing_stopped))
        .route("/PlayingItems/{itemId}/Progress", post(playing_progress))
        .route("/Users/{userId}/PlayingItems/{itemId}", post(playing_start).delete(playing_stopped))
        .route("/Users/{userId}/PlayingItems/{itemId}/Progress", post(playing_progress))
        .route("/AIOStreams/PlayedUpTo/{itemId}", post(no_content_authed))
        .route("/PlayedItems/{itemId}", post(mark_played_root).delete(unmark_played_root))
        .route("/UserPlayedItems/{itemId}", post(mark_played_root).delete(unmark_played_root))
        .route("/UserPlayedItems/{itemId}/delete", get(unmark_played_root).post(unmark_played_root))
        .route("/Users/{userId}/PlayedItems/{itemId}", post(mark_played_user).delete(unmark_played_user))
        .route("/Users/{userId}/PlayedItems/{itemId}/delete", get(unmark_played_user).post(unmark_played_user))
        .route("/FavoriteItems/{itemId}", post(mark_fav_root).delete(unmark_fav_root))
        .route("/UserFavoriteItems/{itemId}", post(mark_fav_root).delete(unmark_fav_root))
        .route("/UserFavoriteItems/{itemId}/delete", get(unmark_fav_root).post(unmark_fav_root))
        .route("/Users/{userId}/FavoriteItems/{itemId}", post(mark_fav_user).delete(unmark_fav_user))
        .route("/Users/{userId}/FavoriteItems/{itemId}/delete", get(unmark_fav_user).post(unmark_fav_user))
        .route("/UserItems/{itemId}/UserData", get(get_user_data_root))
        .route("/Users/{userId}/Items/{itemId}/UserData", get(get_user_data_user))
        .route("/Users/{userId}/Items/{itemId}/Rating", post(set_rating_user).get(get_user_data_user))
        // Playlists
        .route("/Playlists", get(empty_list_handler).post(playlist_create))
        .route("/Playlists/{playlistId}", get(playlist_get).post(playlist_update))
        .route(
            "/Playlists/{playlistId}/Items",
            get(playlist_items_get).post(playlist_items_add).delete(playlist_items_delete),
        )
        .route("/Playlists/{playlistId}/Items/{entryId}/Move/{newIndex}", post(no_content_authed))
        .route("/Playlists/{playlistId}/Users", get(empty_array_handler))
        .route("/Playlists/{playlistId}/Users/{userId}", get(no_content_authed).post(|| async { StatusCode::FORBIDDEN }))
        // SyncPlay
        .route("/SyncPlay/List", get(syncplay_list))
        .route("/SyncPlay/New", post(syncplay_new))
        .route("/SyncPlay/Join", post(syncplay_join))
        .route("/SyncPlay/Leave", post(syncplay_leave))
        .route("/SyncPlay/{target}", get(syncplay_get).post(syncplay_action))
        // Stock client probe stubs
        .route("/Plugins", get(empty_array_handler))
        .route("/ScheduledTasks", get(empty_array_handler))
        .route("/Packages", get(empty_array_handler))
        .route("/Repositories", get(empty_array_handler))
        .route("/Notifications/Types", get(empty_array_handler))
        .route("/Notifications/Services", get(empty_array_handler))
        .route("/Notifications/{userId}/Summary", get(notifications_summary))
        .route("/Notifications/{userId}", get(notifications_list))
        .route("/Auth/Keys", get(empty_array_handler))
        .route("/Auth/PasswordResetProviders", get(empty_array_handler))
        .route("/Auth/Providers", get(empty_array_handler))
        .route("/Environment/Drives", get(empty_array_handler))
        .route("/Library/PhysicalPaths", get(empty_array_handler))
        .route("/Sessions/SyncPlay/List", get(empty_array_handler))
        .route("/Playback/BitrateTest", get(bitrate_test))
        .route("/Channels", get(empty_list_handler))
        .route("/Collections", get(empty_list_handler))
        .route("/Studios", get(empty_list_handler))
        .route("/Artists", get(empty_list_handler))
        .route("/Artists/AlbumArtists", get(empty_list_handler))
        .route("/Years", get(empty_list_handler))
        .route("/Trailers", get(empty_list_handler))
        .route("/MusicGenres", get(empty_list_handler))
        .route("/LiveTv/Recordings", get(empty_list_handler))
        .route("/LiveTv/Timers", get(empty_list_handler))
        .route("/LiveTv/SeriesTimers", get(empty_list_handler))
        .route("/LiveTv/Recordings/Folders", get(empty_list_handler))
        .route("/System/ActivityLog/Entries", get(empty_list_handler))
        .route("/Items/Suggestions", get(empty_list_handler))
        .route("/Users/{userId}/Suggestions", get(empty_list_handler))
        .route("/Users/{userId}/Items/Intros", get(empty_list_handler))
        .route("/Items/{itemId}/Intros", get(empty_list_handler))
        .route("/Users/{userId}/Items/{itemId}/Intros", get(empty_list_handler))
        .route("/Videos/{itemId}/AdditionalParts", get(empty_list_handler))
        .route("/Items/{itemId}/SpecialFeatures", get(empty_array_handler))
        .route("/Users/{userId}/Items/{itemId}/SpecialFeatures", get(empty_array_handler))
        .route("/Items/{itemId}/LocalTrailers", get(empty_array_handler))
        .route("/Users/{userId}/Items/{itemId}/LocalTrailers", get(empty_array_handler))
        .route("/Items/{itemId}/Chapters", get(empty_array_handler))
        .route("/Items/{itemId}/ThemeSongs", get(empty_theme_single))
        .route("/Items/{itemId}/ThemeVideos", get(empty_theme_single))
        .route("/Items/{itemId}/ThemeMedia", get(empty_theme_media))
        .route("/Items/{itemId}/Refresh", post(|| async { StatusCode::NO_CONTENT }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jf_token_roundtrip() {
        let p = TokenPayload {
            u: "11111111-1111-1111-1111-111111111111".to_string(),
            p: "E-abc".to_string(),
            prof: Some("kids".to_string()),
            a: None,
            c: "Infuse".to_string(),
            d: "dev1".to_string(),
            dn: "AppleTV".to_string(),
            v: "7.7".to_string(),
            iat: 1_700_000_000,
        };
        let tok = mint_token(&p);
        let decoded = verify_token(&tok).expect("valid token");
        assert_eq!(decoded.u, p.u);
        assert_eq!(decoded.prof.as_deref(), Some("kids"));
        assert!(verify_token("jf1.tampered.deadbeef").is_none());
    }

    #[test]
    fn mount_detection_variants() {
        assert!(matches!(detect_mount("/jellyfin/System/Info"), MountKind::Root));
        assert!(matches!(detect_mount("/jellyfin/u/myalias/Users/Me"), MountKind::Alias { .. }));
        assert!(matches!(detect_mount("/jellyfin/p/123456/System/Info"), MountKind::Code { .. }));
        assert!(matches!(
            detect_mount("/jellyfin/11111111-1111-1111-1111-111111111111/encpw/Items"),
            MountKind::Creds { .. }
        ));
    }
}
