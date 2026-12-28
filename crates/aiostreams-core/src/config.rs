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

    // Persist an auto-generated key next to the SQLite database so container restarts
    // do not invalidate existing encrypted user credentials and playback tokens.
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

fn env_opt(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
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

fn parse_auth_users(raw: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for entry in raw.split([',', ';']) {
        let trimmed = entry.trim();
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

pub static GLOBAL_CONFIG: Lazy<AppConfig> = Lazy::new(|| {
    AppConfig::from_env().unwrap_or_else(|e| {
        panic!("Failed to initialize AIOStreams-RS configuration: {e}");
    })
});
