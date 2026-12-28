use once_cell::sync::Lazy;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::env;
use std::path::Path;
use thiserror::Error;

#[derive(Debug, Error)]
#[error("Configuration startup error: {0}")]
pub struct ConfigStartupError(pub String);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcConfig {
    pub enabled: bool,
    pub issuer: Option<String>,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub scopes: Vec<String>,
    pub username_claim: String,
    pub link_by_username: bool,
    pub username_prefix: String,
    pub groups_claim: String,
    pub group_permissions: HashMap<String, String>,
    pub default_permissions: String,
    pub allow_local_login: bool,
    pub button_label: String,
    pub auto_redirect: bool,
    pub allow_insecure_requests: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub port: u16,
    pub base_url: String,
    pub internal_url: String,
    pub secret_key: [u8; 32],
    pub secret_key_auto_generated: bool,
    pub internal_secret: String,
    pub database_uri: String,
    pub frontend_dir: Option<String>,
    pub addon_name: String,
    pub addon_id: String,
    pub addon_description: String,
    pub alternate_design: bool,
    pub log_level: String,
    pub log_format: String,
    pub max_addons: usize,
    pub max_stream_expressions: usize,
    pub max_stream_expression_length: usize,
    pub max_formatter_template_length: usize,
    pub default_timeout_ms: u64,
    pub disable_self_scraping: bool,
    pub enable_search_api: bool,
    pub enable_nab_api: bool,
    pub provide_stream_data: Option<bool>,
    pub auth_users: HashMap<String, String>,
    pub auth_permissions: HashMap<String, Vec<String>>,
    pub auth_admins: Vec<String>,
    pub auth_proxy: Vec<String>,
    pub auth_required: bool,
    pub config_access_key: Option<String>,
    pub session_ttl_seconds: u64,
    pub config_sessions_enabled: bool,
    pub config_session_ttl_seconds: u64,
    pub config_session_max_ttl_seconds: u64,
    pub oidc: OidcConfig,
    pub stremthru_url: Option<String>,
    pub mediaflow_url: Option<String>,
    pub tmdb_api_key: Option<String>,
    pub tmdb_access_token: Option<String>,
    pub tvdb_api_key: Option<String>,
    pub manifest_cache_ttl_secs: u64,
    pub stream_cache_ttl_secs: u64,
    pub catalog_cache_ttl_secs: u64,
    pub meta_cache_ttl_secs: u64,
    pub subtitle_cache_ttl_secs: u64,
    pub pipeline_cache_ttl_secs: u64,
    pub max_cache_size: usize,
    pub analytics_enabled: bool,
    pub user_analytics_enabled: bool,
    pub system_lifecycle_enabled: bool,
    pub allow_app_reports: bool,
    pub jellyfin_enabled: bool,
    pub jellyfin_url: Option<String>,
    pub google_client_id: Option<String>,
    pub google_client_secret: Option<String>,
    pub google_redirect_uri: Option<String>,
    pub proxy_connection_limit: usize,
    pub proxy_bandwidth_limit: u64,
}

impl AppConfig {
    pub fn from_env() -> Result<Self, ConfigStartupError> {
        let _ = dotenvy::dotenv();

        let port: u16 = match env_opt("PORT") {
            Some(raw) => raw.parse::<u16>().map_err(|_| {
                ConfigStartupError(format!("PORT must be a valid TCP port (1-65535), got '{raw}'"))
            })?,
            None => 3000,
        };
        if port == 0 {
            return Err(ConfigStartupError("PORT cannot be 0".to_string()));
        }

        let base_url = match env_opt("BASE_URL") {
            Some(raw) => {
                let normalized = raw.trim_end_matches('/').to_string();
                if !normalized.starts_with("http://") && !normalized.starts_with("https://") {
                    return Err(ConfigStartupError(format!(
                        "BASE_URL must start with http:// or https://, got '{raw}'"
                    )));
                }
                normalized
            }
            None => format!("http://localhost:{port}"),
        };

        let internal_url = match env_opt("INTERNAL_URL") {
            Some(raw) => {
                let normalized = raw.trim_end_matches('/').to_string();
                if !normalized.starts_with("http://") && !normalized.starts_with("https://") {
                    return Err(ConfigStartupError(format!(
                        "INTERNAL_URL must start with http:// or https://, got '{raw}'"
                    )));
                }
                normalized
            }
            None => format!("http://127.0.0.1:{port}"),
        };

        let database_uri = env_opt("DATABASE_URI")
            .unwrap_or_else(|| "sqlite://./data/aiostreams.db".to_string());
        if database_uri.starts_with("postgres://") || database_uri.starts_with("postgresql://") {
            return Err(ConfigStartupError(
                "DATABASE_URI uses PostgreSQL, which is not supported in this SQLite build; set DATABASE_URI=sqlite:///app/data/aiostreams.db".to_string(),
            ));
        }

        let sqlite_target = resolve_sqlite_path(&database_uri);
        let (secret_key, secret_key_auto_generated) = resolve_secret_key(&sqlite_target)?;

        let mut internal_bytes = [0u8; 24];
        rand::rngs::OsRng.fill_bytes(&mut internal_bytes);
        let internal_secret =
            env_opt("INTERNAL_SECRET").unwrap_or_else(|| hex::encode(internal_bytes));

        let frontend_dir = env_opt("FRONTEND_DIR");
        let addon_name = env_opt("ADDON_NAME").unwrap_or_else(|| "AIOStreams-RS".to_string());
        let addon_id = env_opt("ADDON_ID").unwrap_or_else(|| "com.aiostreams.rs".to_string());
        let addon_description = env_opt("ADDON_DESCRIPTION").unwrap_or_else(|| {
            "One addon for all your sources — Rust reimplementation of AIOStreams v2.39.3"
                .to_string()
        });

        let alternate_design = env_bool("ALTERNATE_DESIGN", false);
        let log_level = env_opt("LOG_LEVEL").unwrap_or_else(|| "info".to_string());
        let log_format = env_opt("LOG_FORMAT")
            .map(|s| s.to_lowercase())
            .unwrap_or_else(|| "text".to_string());

        let max_addons = env_usize("MAX_ADDONS", 30);
        let max_stream_expressions = env_usize("MAX_STREAM_EXPRESSIONS", 25);
        let max_stream_expression_length = env_usize("MAX_STREAM_EXPRESSION_LENGTH", 2000);
        let max_formatter_template_length = env_usize("MAX_FORMATTER_TEMPLATE_LENGTH", 10000);
        let default_timeout_ms = env_u64("DEFAULT_TIMEOUT", 15_000);
        let disable_self_scraping = env_bool("DISABLE_SELF_SCRAPING", true);
        let enable_search_api = env_bool("ENABLE_SEARCH_API", true);
        let enable_nab_api = env_bool("ENABLE_NAB_API", true);

        let provide_stream_data = env_opt("PROVIDE_STREAM_DATA").and_then(|v| {
            match v.to_lowercase().as_str() {
                "true" | "1" | "yes" => Some(true),
                "false" | "0" | "no" => Some(false),
                _ => None,
            }
        });

        let auth_users = parse_auth_users(&env_opt("AIOSTREAMS_AUTH").unwrap_or_default());
        let auth_permissions =
            parse_auth_permissions(&env_opt("AIOSTREAMS_AUTH_PERMISSIONS").unwrap_or_default())?;
        let auth_admins = parse_csv(&env_opt("AIOSTREAMS_AUTH_ADMINS").unwrap_or_default());
        let auth_proxy = parse_csv(&env_opt("AIOSTREAMS_AUTH_PROXY").unwrap_or_default());
        let auth_required = env_bool("AIOSTREAMS_AUTH_REQUIRED", false);
        let config_access_key = resolve_config_access_key(auth_required, &sqlite_target);
        let session_ttl_seconds = env_u64("SESSION_TTL_SECONDS", 86_400).max(60);
        let config_sessions_enabled = env_bool("CONFIG_SESSIONS_ENABLED", true);
        let config_session_ttl_seconds = env_u64("CONFIG_SESSION_TTL_SECONDS", 2_592_000).max(60);
        let config_session_max_ttl_seconds =
            env_u64("CONFIG_SESSION_MAX_TTL_SECONDS", 7_776_000).max(60);

        let oidc = OidcConfig {
            enabled: env_bool("AIOSTREAMS_OIDC_ENABLED", false),
            issuer: env_opt("AIOSTREAMS_OIDC_ISSUER"),
            client_id: env_opt("AIOSTREAMS_OIDC_CLIENT_ID"),
            client_secret: env_opt("AIOSTREAMS_OIDC_CLIENT_SECRET"),
            scopes: env_opt("AIOSTREAMS_OIDC_SCOPES")
                .map(|s| {
                    s.split([',', ' '])
                        .map(|x| x.trim().to_string())
                        .filter(|x| !x.is_empty())
                        .collect()
                })
                .unwrap_or_else(|| {
                    vec![
                        "openid".to_string(),
                        "profile".to_string(),
                        "email".to_string(),
                    ]
                }),
            username_claim: env_opt("AIOSTREAMS_OIDC_USERNAME_CLAIM")
                .unwrap_or_else(|| "preferred_username".to_string()),
            link_by_username: env_bool("AIOSTREAMS_OIDC_LINK_BY_USERNAME", false),
            username_prefix: env_opt("AIOSTREAMS_OIDC_USERNAME_PREFIX").unwrap_or_default(),
            groups_claim: env_opt("AIOSTREAMS_OIDC_GROUPS_CLAIM")
                .unwrap_or_else(|| "groups".to_string()),
            group_permissions: parse_oidc_group_permissions(
                &env_opt("AIOSTREAMS_OIDC_GROUP_PERMISSIONS").unwrap_or_default(),
            ),
            default_permissions: env_opt("AIOSTREAMS_OIDC_DEFAULT_PERMISSIONS").unwrap_or_default(),
            allow_local_login: env_bool("AIOSTREAMS_OIDC_ALLOW_LOCAL_LOGIN", true),
            button_label: env_opt("AIOSTREAMS_OIDC_BUTTON_LABEL")
                .unwrap_or_else(|| "Sign in with SSO".to_string()),
            auto_redirect: env_bool("AIOSTREAMS_OIDC_AUTO_REDIRECT", false),
            allow_insecure_requests: env_bool("AIOSTREAMS_OIDC_ALLOW_INSECURE_REQUESTS", false),
        };

        let stremthru_url = env_opt("STREMTHRU_URL").map(|s| s.trim_end_matches('/').to_string());
        let mediaflow_url = env_opt("MEDIAFLOW_URL").map(|s| s.trim_end_matches('/').to_string());
        let tmdb_api_key = env_opt("TMDB_API_KEY");
        let tmdb_access_token = env_opt("TMDB_ACCESS_TOKEN");
        let tvdb_api_key = env_opt("TVDB_API_KEY");

        Ok(Self {
            port,
            base_url,
            internal_url,
            secret_key,
            secret_key_auto_generated,
            internal_secret,
            database_uri,
            frontend_dir,
            addon_name,
            addon_id,
            addon_description,
            alternate_design,
            log_level,
            log_format,
            max_addons,
            max_stream_expressions,
            max_stream_expression_length,
            max_formatter_template_length,
            default_timeout_ms,
            disable_self_scraping,
            enable_search_api,
            enable_nab_api,
            provide_stream_data,
            auth_users,
            auth_permissions,
            auth_admins,
            auth_proxy,
            auth_required,
            config_access_key,
            session_ttl_seconds,
            config_sessions_enabled,
            config_session_ttl_seconds,
            config_session_max_ttl_seconds,
            oidc,
            stremthru_url,
            mediaflow_url,
            tmdb_api_key,
            tmdb_access_token,
            tvdb_api_key,
            manifest_cache_ttl_secs: env_u64("MANIFEST_CACHE_TTL", 3600),
            stream_cache_ttl_secs: env_u64("STREAM_CACHE_TTL", 300),
            catalog_cache_ttl_secs: env_u64("CATALOG_CACHE_TTL", 900),
            meta_cache_ttl_secs: env_u64("META_CACHE_TTL", 3600),
            subtitle_cache_ttl_secs: env_u64("SUBTITLE_CACHE_TTL", 3600),
            pipeline_cache_ttl_secs: env_u64("PIPELINE_CACHE_TTL", 60),
            max_cache_size: env_usize("MAX_CACHE_SIZE", 5000),
            analytics_enabled: env_bool("ANALYTICS_ENABLED", true),
            user_analytics_enabled: env_bool("USER_ANALYTICS_ENABLED", true),
            system_lifecycle_enabled: env_bool("SYSTEM_LIFECYCLE_ENABLED", false),
            allow_app_reports: env_bool("ALLOW_APP_REPORTS", true),
            jellyfin_enabled: env_bool("JELLYFIN_ENABLED", false),
            jellyfin_url: env_opt("JELLYFIN_URL").map(|s| s.trim_end_matches('/').to_string()),
            google_client_id: env_opt("GOOGLE_CLIENT_ID"),
            google_client_secret: env_opt("GOOGLE_CLIENT_SECRET"),
            google_redirect_uri: env_opt("GOOGLE_REDIRECT_URI"),
            proxy_connection_limit: env_usize("BUILTIN_PROXY_CONNECTION_LIMIT", 0),
            proxy_bandwidth_limit: env_u64("BUILTIN_PROXY_BANDWIDTH_LIMIT", 0),
        })
    }

    pub fn sqlite_path(&self) -> String {
        resolve_sqlite_path(&self.database_uri)
    }
}

fn resolve_sqlite_path(database_uri: &str) -> String {
    if let Some(rest) = database_uri.strip_prefix("sqlite://") {
        if rest == ":memory:" || rest.is_empty() {
            return ":memory:".to_string();
        }
        rest.to_string()
    } else {
        database_uri.to_string()
    }
}

fn parse_secret_key_hex(hex_str: &str) -> Result<[u8; 32], ConfigStartupError> {
    let bytes = hex::decode(hex_str.trim())
        .map_err(|e| ConfigStartupError(format!("Invalid SECRET_KEY hex string: {e}")))?;
    if bytes.len() != 32 {
        return Err(ConfigStartupError(format!(
            "SECRET_KEY must be 64 hex characters (32 bytes), got {} bytes",
            bytes.len()
        )));
    }
    let mut arr = [0u8; 32];
    arr.copy_from_slice(&bytes);
    Ok(arr)
}

fn resolve_secret_key(sqlite_path: &str) -> Result<([u8; 32], bool), ConfigStartupError> {
    if let Some(hex_str) = env_opt("SECRET_KEY").or_else(|| env_opt("SESSION_SECRET")) {
        return Ok((parse_secret_key_hex(&hex_str)?, false));
    }

    if cfg!(test) {
        return Ok(([0x42u8; 32], true));
    }

    if sqlite_path != ":memory:" {
        if let Some(parent) = Path::new(sqlite_path).parent() {
            let key_file = if parent.as_os_str().is_empty() {
                Path::new(".secret_key").to_path_buf()
            } else {
                parent.join(".secret_key")
            };
            if let Ok(existing) = std::fs::read_to_string(&key_file) {
                if let Ok(parsed) = parse_secret_key_hex(&existing) {
                    return Ok((parsed, true));
                }
            }
            let mut arr = [0u8; 32];
            rand::rngs::OsRng.fill_bytes(&mut arr);
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
            }
            let _ = std::fs::write(&key_file, hex::encode(arr));
            return Ok((arr, true));
        }
    }

    let mut arr = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut arr);
    Ok((arr, true))
}

fn resolve_config_access_key(auth_required: bool, sqlite_path: &str) -> Option<String> {
    if let Some(key) = env_opt("CONFIG_ACCESS_KEY") {
        return Some(key);
    }
    if let Some(legacy) = env_opt("ADDON_PASSWORD") {
        if let Some(first) = legacy.split(',').map(|p| p.trim()).find(|p| !p.is_empty()) {
            return Some(first.to_string());
        }
    }
    if !auth_required {
        return None;
    }
    if cfg!(test) {
        return Some("test-config-access-key".to_string());
    }
    if sqlite_path != ":memory:" {
        if let Some(parent) = Path::new(sqlite_path).parent() {
            let key_file = if parent.as_os_str().is_empty() {
                Path::new(".config_access_key").to_path_buf()
            } else {
                parent.join(".config_access_key")
            };
            if let Ok(existing) = std::fs::read_to_string(&key_file) {
                let trimmed = existing.trim().to_string();
                if !trimmed.is_empty() {
                    return Some(trimmed);
                }
            }
            let mut bytes = [0u8; 24];
            rand::rngs::OsRng.fill_bytes(&mut bytes);
            let generated = hex::encode(bytes);
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
            }
            let _ = std::fs::write(&key_file, &generated);
            return Some(generated);
        }
    }
    let mut bytes = [0u8; 24];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    Some(hex::encode(bytes))
}

fn strip_matching_quotes(s: &str) -> &str {
    let bytes = s.as_bytes();
    if bytes.len() >= 2
        && ((bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"')
            || (bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\''))
    {
        s[1..s.len() - 1].trim()
    } else {
        s
    }
}

fn env_opt(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|v| strip_matching_quotes(v.trim()).to_string())
        .filter(|v| !v.is_empty())
}

fn env_bool(key: &str, default: bool) -> bool {
    env_opt(key)
        .and_then(|v| match v.to_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        })
        .unwrap_or(default)
}

fn env_usize(key: &str, default: usize) -> usize {
    env_opt(key).and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
    env_opt(key).and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn parse_csv(raw: &str) -> Vec<String> {
    raw.split([',', ';'])
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn parse_auth_users(raw: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for entry in raw.split([',', ';']) {
        let trimmed = strip_matching_quotes(entry.trim());
        if trimmed.is_empty() {
            continue;
        }
        if let Some((user, pass)) = trimmed.split_once(':') {
            let u = user.trim();
            let p = pass.trim();
            if !u.is_empty() && !p.is_empty() {
                map.insert(u.to_string(), p.to_string());
            }
        }
    }
    map
}

fn parse_auth_permissions(
    raw: &str,
) -> Result<HashMap<String, Vec<String>>, ConfigStartupError> {
    let mut map = HashMap::new();
    for entry in raw.split([',', ';']) {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((user, spec)) = trimmed.split_once('=') else {
            return Err(ConfigStartupError(format!(
                "Invalid AIOSTREAMS_AUTH_PERMISSIONS entry '{trimmed}'; expected user=perm1|perm2"
            )));
        };
        let u = user.trim();
        let s = spec.trim();
        if u.is_empty() {
            return Err(ConfigStartupError(format!(
                "Empty username in AIOSTREAMS_AUTH_PERMISSIONS entry '{trimmed}'"
            )));
        }
        if s.eq_ignore_ascii_case("none") || s.is_empty() {
            map.insert(u.to_string(), Vec::new());
            continue;
        }
        let perms: Vec<String> = s
            .split('|')
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect();
        map.insert(u.to_string(), perms);
    }
    Ok(map)
}

fn parse_oidc_group_permissions(raw: &str) -> HashMap<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return HashMap::new();
    }
    if trimmed.starts_with('{') {
        if let Ok(parsed) = serde_json::from_str::<HashMap<String, String>>(trimmed) {
            return parsed;
        }
    }
    let mut map = HashMap::new();
    for entry in trimmed.split(',') {
        let e = entry.trim();
        if let Some((group, spec)) = e.split_once('=') {
            let g = group.trim();
            let s = spec.trim();
            if !g.is_empty() {
                map.insert(g.to_string(), s.to_string());
            }
        }
    }
    map
}

pub static GLOBAL_CONFIG: Lazy<AppConfig> = Lazy::new(|| {
    AppConfig::from_env().unwrap_or_else(|e| {
        panic!("Failed to initialize AIOStreams-RS configuration: {e}");
    })
});
