use futures::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

use crate::models::{NameableRegex, StreamExpressionEntry, UserData};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncUrlError {
    pub url: String,
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncResolveResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub patterns: Option<Vec<NameableRegex>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expressions: Option<Vec<StreamExpressionEntry>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub errors: Option<Vec<SyncUrlError>>,
}

pub async fn resolve_synced_regex(
    http: &reqwest::Client,
    urls: &[String],
) -> (Vec<NameableRegex>, Vec<SyncUrlError>) {
    let futs = urls.iter().map(|u| fetch_regex_url(http, u));
    let results = join_all(futs).await;
    let mut items = Vec::new();
    let mut errors = Vec::new();
    for (url, res) in urls.iter().zip(results) {
        match res {
            Ok(list) => items.extend(list),
            Err(err) => errors.push(SyncUrlError {
                url: url.clone(),
                error: err,
            }),
        }
    }
    (items, errors)
}

pub async fn resolve_synced_sel(
    http: &reqwest::Client,
    urls: &[String],
) -> (Vec<StreamExpressionEntry>, Vec<SyncUrlError>) {
    let futs = urls.iter().map(|u| fetch_sel_url(http, u));
    let results = join_all(futs).await;
    let mut items = Vec::new();
    let mut errors = Vec::new();
    for (url, res) in urls.iter().zip(results) {
        match res {
            Ok(list) => items.extend(list),
            Err(err) => errors.push(SyncUrlError {
                url: url.clone(),
                error: err,
            }),
        }
    }
    (items, errors)
}

async fn fetch_regex_url(http: &reqwest::Client, url: &str) -> Result<Vec<NameableRegex>, String> {
    let resp = http
        .get(url)
        .timeout(Duration::from_secs(8))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let val: Value = resp.json().await.map_err(|e| e.to_string())?;
    let arr = val
        .as_array()
        .or_else(|| val.get("values").and_then(|v| v.as_array()))
        .ok_or_else(|| "Expected JSON array of regex entries".to_string())?;
    let mut out = Vec::new();
    for entry in arr {
        if let Some(pat) = entry.as_str() {
            out.push(NameableRegex {
                pattern: pat.to_string(),
                name: None,
            });
        } else if let Some(pat) = entry.get("pattern").and_then(|v| v.as_str()) {
            out.push(NameableRegex {
                pattern: pat.to_string(),
                name: entry.get("name").and_then(|v| v.as_str()).map(String::from),
            });
        }
    }
    Ok(out)
}

async fn fetch_sel_url(
    http: &reqwest::Client,
    url: &str,
) -> Result<Vec<StreamExpressionEntry>, String> {
    let resp = http
        .get(url)
        .timeout(Duration::from_secs(8))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let val: Value = resp.json().await.map_err(|e| e.to_string())?;
    let arr = val
        .as_array()
        .or_else(|| val.get("values").and_then(|v| v.as_array()))
        .ok_or_else(|| "Expected JSON array of stream expressions".to_string())?;
    let mut out = Vec::new();
    for entry in arr {
        if let Some(expr) = entry.as_str() {
            out.push(StreamExpressionEntry {
                expression: expr.to_string(),
                enabled: true,
            });
        } else if let Some(expr) = entry.get("expression").and_then(|v| v.as_str()) {
            out.push(StreamExpressionEntry {
                expression: expr.to_string(),
                enabled: entry
                    .get("enabled")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true),
            });
        }
    }
    Ok(out)
}

/// Merges `parent` configuration beneath `child` configuration (used for `parentConfig` inheritance).
pub fn merge_configs(parent: &UserData, child: &UserData) -> UserData {
    let mut merged = child.clone();
    if merged.presets.is_none() {
        merged.presets = parent.presets.clone();
    }
    if merged.services.is_none() {
        merged.services = parent.services.clone();
    }
    if merged.proxy.is_none() {
        merged.proxy = parent.proxy.clone();
    }
    if merged.deduplicator.is_none() {
        merged.deduplicator = parent.deduplicator.clone();
    }
    if merged.result_limits.is_none() {
        merged.result_limits = parent.result_limits.clone();
    }
    if merged.tmdb_api_key.is_none() {
        merged.tmdb_api_key = parent.tmdb_api_key.clone();
    }
    if merged.tmdb_access_token.is_none() {
        merged.tmdb_access_token = parent.tmdb_access_token.clone();
    }
    if merged.tvdb_api_key.is_none() {
        merged.tvdb_api_key = parent.tvdb_api_key.clone();
    }
    if merged.rpdb_api_key.is_none() {
        merged.rpdb_api_key = parent.rpdb_api_key.clone();
    }
    if merged.top_poster_api_key.is_none() {
        merged.top_poster_api_key = parent.top_poster_api_key.clone();
    }
    if merged.addon_name.is_none() {
        merged.addon_name = parent.addon_name.clone();
    }
    merged.trusted = Some(parent.trusted.unwrap_or(false) || child.trusted.unwrap_or(false));
    merged
}
