use once_cell::sync::Lazy;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::env;
use thiserror::Error;

#[derive(Debug, Error)]
#[error("Configuration startup error: {0}")]
pub struct ConfigStartupError(pub String);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub port: u16,
    pub base_url: String,
    pub secret_key: [u8; 32],
    pub internal_secret: String,
    pub database_uri: String,
    pub addon_name: String,
    pub addon_id: String,
    pub addon_description: String,
    pub alternate_design: bool,
    pub log_level: String,
    pub max_addons: usize,
    pub max_stream_expressions: usize,
    pub max_stream_expression_length: usize,
    pub max_formatter_template_length: usize,
    pub default_timeout_ms: u64,
    pub disable_self_scraping: bool,
    pub enable_search_api: bool,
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

        let port: u16 = env::var("PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(3000);

        let base_url = env::var("BASE_URL")
            .unwrap_or_else(|_| format!("http://localhost:{port}"))
            .trim_end_matches('/')
            .to_string();

        let secret_key = match env::var("SECRET_KEY") {
            Ok(hex_str) if !hex_str.trim().is_empty() => {
                let bytes = hex::decode(hex_str.trim()).map_err(|e| {
                    ConfigStartupError(format!("Invalid SECRET_KEY hex string: {e}"))
                })?;
                if bytes.len() != 32 {
                    return Err(ConfigStartupError(format!(
                        "SECRET_KEY must be 64 hex characters (32 bytes), got {} bytes",
                        bytes.len()
                    )));
                }
                let mut arr = [0u8; 32];
                arr.copy_from_slice(&bytes);
                arr
            }
            _ => {
                // Deterministic fallback derived from a random runtime key or test default.
                let mut arr = [0u8; 32];
                if cfg!(test) {
                    arr.copy_from_slice(&[0x42u8; 32]);
                } else {
                    rand::rngs::OsRng.fill_bytes(&mut arr);
                }
                arr
            }
        };

        let mut internal_bytes = [0u8; 24];
        rand::rngs::OsRng.fill_bytes(&mut internal_bytes);
        let internal_secret = env::var("INTERNAL_SECRET")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| hex::encode(internal_bytes));

        let database_uri = env::var("DATABASE_URI")
            .unwrap_or_else(|_| "sqlite://./data/aiostreams.db".to_string());

        let addon_name = env::var("ADDON_NAME").unwrap_or_else(|_| "AIOStreams-RS".to_string());
        let addon_id = env::var("ADDON_ID").unwrap_or_else(|_| "com.aiostreams.rs".to_string());
        let addon_description = env::var("ADDON_DESCRIPTION").unwrap_or_else(|_| {
            "One addon for all your sources — Rust reimplementation of AIOStreams v2.39.3"
                .to_string()
        });

        let alternate_design = env_bool("ALTERNATE_DESIGN", false);
        let log_level = env::var("LOG_LEVEL").unwrap_or_else(|_| "info".to_string());
        let max_addons = env_usize("MAX_ADDONS", 30);
        let max_stream_expressions = env_usize("MAX_STREAM_EXPRESSIONS", 25);
        let max_stream_expression_length = env_usize("MAX_STREAM_EXPRESSION_LENGTH", 2000);
        let max_formatter_template_length = env_usize("MAX_FORMATTER_TEMPLATE_LENGTH", 10000);
        let default_timeout_ms = env_u64("DEFAULT_TIMEOUT", 15_000);
        let disable_self_scraping = env_bool("DISABLE_SELF_SCRAPING", true);
        let enable_search_api = env_bool("ENABLE_SEARCH_API", true);

        let provide_stream_data = env::var("PROVIDE_STREAM_DATA").ok().and_then(|v| {
            match v.trim().to_lowercase().as_str() {
                "true" | "1" => Some(true),
                "false" | "0" => Some(false),
                _ => None,
            }
        });

        let auth_users = parse_auth_users(&env::var("AIOSTREAMS_AUTH").unwrap_or_default());

        let stremthru_url = env::var("STREMTHRU_URL").ok().filter(|s| !s.is_empty());
        let mediaflow_url = env::var("MEDIAFLOW_URL").ok().filter(|s| !s.is_empty());
        let tmdb_api_key = env::var("TMDB_API_KEY").ok().filter(|s| !s.is_empty());
        let tmdb_access_token = env::var("TMDB_ACCESS_TOKEN").ok().filter(|s| !s.is_empty());
        let tvdb_api_key = env::var("TVDB_API_KEY").ok().filter(|s| !s.is_empty());

        Ok(Self {
            port,
            base_url,
            secret_key,
            internal_secret,
            database_uri,
            addon_name,
            addon_id,
            addon_description,
            alternate_design,
            log_level,
            max_addons,
            max_stream_expressions,
            max_stream_expression_length,
            max_formatter_template_length,
            default_timeout_ms,
            disable_self_scraping,
            enable_search_api,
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
        if let Some(rest) = self.database_uri.strip_prefix("sqlite://") {
            if rest == ":memory:" || rest.is_empty() {
                return ":memory:".to_string();
            }
            rest.to_string()
        } else {
            self.database_uri.clone()
        }
    }
}

fn env_bool(key: &str, default: bool) -> bool {
    env::var(key)
        .ok()
        .map(|v| matches!(v.trim().to_lowercase().as_str(), "true" | "1" | "yes"))
        .unwrap_or(default)
}

fn env_usize(key: &str, default: usize) -> usize {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
    env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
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
