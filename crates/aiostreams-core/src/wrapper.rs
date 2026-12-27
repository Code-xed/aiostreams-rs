use once_cell::sync::Lazy;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use std::time::{Duration, Instant};
use urlencoding::encode;

use crate::cache::BoundedCache;
use crate::config::GLOBAL_CONFIG;
use crate::error::{ApiError, ErrorCode};
use crate::models::{
    Addon, AddonCatalog, AddonCatalogResponse, CatalogResponse, Manifest, Meta, MetaPreview,
    MetaResponse, ParsedStream, StreamResponse, Subtitle, SubtitleResponse,
};
use crate::parser::StreamParser;

static MANIFEST_CACHE: Lazy<BoundedCache<String, Manifest>> =
    Lazy::new(|| BoundedCache::new(GLOBAL_CONFIG.max_cache_size));
static STREAMS_CACHE: Lazy<BoundedCache<String, Vec<ParsedStream>>> =
    Lazy::new(|| BoundedCache::new(GLOBAL_CONFIG.max_cache_size));
static CATALOG_CACHE: Lazy<BoundedCache<String, Vec<MetaPreview>>> =
    Lazy::new(|| BoundedCache::new(GLOBAL_CONFIG.max_cache_size));
static META_CACHE: Lazy<BoundedCache<String, Meta>> =
    Lazy::new(|| BoundedCache::new(GLOBAL_CONFIG.max_cache_size));
static SUBTITLE_CACHE: Lazy<BoundedCache<String, Vec<Subtitle>>> =
    Lazy::new(|| BoundedCache::new(GLOBAL_CONFIG.max_cache_size));
static ADDON_CATALOG_CACHE: Lazy<BoundedCache<String, Vec<AddonCatalog>>> =
    Lazy::new(|| BoundedCache::new(GLOBAL_CONFIG.max_cache_size));

pub struct AddonWrapper {
    addon: Addon,
    manifest_url: String,
    base_url: String,
    http: reqwest::Client,
}

impl AddonWrapper {
    pub fn new(addon: Addon, http: reqwest::Client) -> Self {
        let manifest_url = addon.manifest_url.replace("stremio://", "https://");
        let base_url = manifest_url
            .rsplit_once('/')
            .map(|(b, _)| b.to_string())
            .unwrap_or_else(|| manifest_url.clone());
        Self {
            addon,
            manifest_url,
            base_url,
            http,
        }
    }

    pub async fn get_manifest(&self, bypass_cache: bool) -> Result<Manifest, ApiError> {
        if !bypass_cache {
            if let Some(cached) = MANIFEST_CACHE.get(&self.manifest_url) {
                return Ok(cached);
            }
        }
        let manifest: Manifest = self.fetch_json(&self.manifest_url).await?;
        MANIFEST_CACHE.set(
            self.manifest_url.clone(),
            manifest.clone(),
            GLOBAL_CONFIG.manifest_cache_ttl_secs,
        );
        Ok(manifest)
    }

    pub async fn get_streams(
        &self,
        media_type: &str,
        id: &str,
    ) -> Result<Vec<ParsedStream>, ApiError> {
        let url = format!(
            "{}/stream/{}/{}.json",
            self.base_url,
            encode(media_type),
            encode(id)
        );
        let cache_key = format!("{}|{}", self.addon.instance_id.as_deref().unwrap_or(""), url);
        if let Some(cached) = STREAMS_CACHE.get(&cache_key) {
            return Ok(cached);
        }
        let resp: StreamResponse = self.fetch_json(&url).await?;
        let parser = StreamParser::new(self.addon.clone());
        let parsed: Vec<ParsedStream> = resp
            .streams
            .into_iter()
            .filter_map(|s| parser.parse(s))
            .collect();
        STREAMS_CACHE.set(
            cache_key,
            parsed.clone(),
            GLOBAL_CONFIG.stream_cache_ttl_secs,
        );
        Ok(parsed)
    }

    pub async fn get_catalog(
        &self,
        media_type: &str,
        id: &str,
        extras: Option<&str>,
    ) -> Result<Vec<MetaPreview>, ApiError> {
        let url = match extras {
            Some(e) if !e.is_empty() => format!(
                "{}/catalog/{}/{}/{}.json",
                self.base_url,
                encode(media_type),
                encode(id),
                e.trim_end_matches(".json")
            ),
            _ => format!(
                "{}/catalog/{}/{}.json",
                self.base_url,
                encode(media_type),
                encode(id)
            ),
        };
        if let Some(cached) = CATALOG_CACHE.get(&url) {
            return Ok(cached);
        }
        let resp: CatalogResponse = self.fetch_json(&url).await?;
        CATALOG_CACHE.set(
            url,
            resp.metas.clone(),
            GLOBAL_CONFIG.catalog_cache_ttl_secs,
        );
        Ok(resp.metas)
    }

    pub async fn get_meta(&self, media_type: &str, id: &str) -> Result<Meta, ApiError> {
        let url = format!(
            "{}/meta/{}/{}.json",
            self.base_url,
            encode(media_type),
            encode(id)
        );
        if let Some(cached) = META_CACHE.get(&url) {
            return Ok(cached);
        }
        let resp: MetaResponse = self.fetch_json(&url).await?;
        META_CACHE.set(url, resp.meta.clone(), GLOBAL_CONFIG.meta_cache_ttl_secs);
        Ok(resp.meta)
    }

    pub async fn get_subtitles(
        &self,
        media_type: &str,
        id: &str,
        extras: Option<&str>,
    ) -> Result<Vec<Subtitle>, ApiError> {
        let url = match extras {
            Some(e) if !e.is_empty() => format!(
                "{}/subtitles/{}/{}/{}.json",
                self.base_url,
                encode(media_type),
                encode(id),
                e.trim_end_matches(".json")
            ),
            _ => format!(
                "{}/subtitles/{}/{}.json",
                self.base_url,
                encode(media_type),
                encode(id)
            ),
        };
        if let Some(cached) = SUBTITLE_CACHE.get(&url) {
            return Ok(cached);
        }
        let resp: SubtitleResponse = self.fetch_json(&url).await?;
        SUBTITLE_CACHE.set(
            url,
            resp.subtitles.clone(),
            GLOBAL_CONFIG.subtitle_cache_ttl_secs,
        );
        Ok(resp.subtitles)
    }

    pub async fn get_addon_catalog(
        &self,
        media_type: &str,
        id: &str,
    ) -> Result<Vec<AddonCatalog>, ApiError> {
        let url = format!(
            "{}/addon_catalog/{}/{}.json",
            self.base_url,
            encode(media_type),
            encode(id)
        );
        if let Some(cached) = ADDON_CATALOG_CACHE.get(&url) {
            return Ok(cached);
        }
        let resp: AddonCatalogResponse = self.fetch_json(&url).await?;
        ADDON_CATALOG_CACHE.set(
            url,
            resp.addons.clone(),
            GLOBAL_CONFIG.catalog_cache_ttl_secs,
        );
        Ok(resp.addons)
    }

    async fn fetch_json<T: serde::de::DeserializeOwned>(&self, url: &str) -> Result<T, ApiError> {
        let _start = Instant::now();
        let mut headers = HeaderMap::new();
        if let Some(ref custom) = self.addon.headers {
            for (k, v) in custom {
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    headers.insert(hn, hv);
                }
            }
        }
        if let Some(ref ip) = self.addon.ip {
            if let Ok(hv) = HeaderValue::from_str(ip) {
                headers.insert(HeaderName::from_static("x-client-ip"), hv.clone());
                headers.insert(HeaderName::from_static("x-forwarded-for"), hv);
            }
        }
        if url.contains("/builtins/") {
            if let Ok(hv) = HeaderValue::from_str(&GLOBAL_CONFIG.internal_secret) {
                headers.insert(HeaderName::from_static("x-aiostreams-internal-secret"), hv);
            }
        }

        let timeout = Duration::from_millis(self.addon.timeout.max(1000));
        let resp = self
            .http
            .get(url)
            .headers(headers)
            .timeout(timeout)
            .send()
            .await
            .map_err(|e| {
                ApiError::with_message(ErrorCode::UpstreamError, format!("Request failed: {e}"))
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ApiError::with_message(
                ErrorCode::UpstreamError,
                format!("HTTP {status}: {}", body.chars().take(200).collect::<String>()),
            ));
        }

        resp.json::<T>().await.map_err(|e| {
            ApiError::with_message(
                ErrorCode::UpstreamError,
                format!("Invalid JSON response from addon: {e}"),
            )
        })
    }
}
