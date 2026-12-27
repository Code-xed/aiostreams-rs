use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use urlencoding::encode;

use crate::error::{ApiError, ErrorCode};
use crate::models::{Addon, ParsedStream, StreamContext, StreamServiceInfo, UserData};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DebridMagnetCheckResult {
    pub hash: String,
    pub cached: bool,
    pub files: Vec<DebridFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DebridFile {
    pub id: Option<String>,
    pub name: String,
    pub size: u64,
    pub index: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LibraryItem {
    pub id: String,
    pub name: String,
    pub size: Option<u64>,
    pub url: Option<String>,
    pub info_hash: Option<String>,
}

#[async_trait]
pub trait DebridService: Send + Sync {
    fn service_id(&self) -> &'static str;
    fn supports_torrents(&self) -> bool;
    fn supports_usenet(&self) -> bool;

    async fn check_magnets(
        &self,
        hashes: &[String],
    ) -> Result<HashMap<String, DebridMagnetCheckResult>, ApiError>;

    async fn resolve(
        &self,
        magnet_or_url: &str,
        file_idx: Option<u32>,
        filename: Option<&str>,
    ) -> Result<Option<String>, ApiError>;

    async fn list_library(&self) -> Result<Vec<LibraryItem>, ApiError> {
        Ok(Vec::new())
    }
}

pub struct RealDebridService {
    http: reqwest::Client,
    token: String,
}

impl RealDebridService {
    pub fn new(http: reqwest::Client, token: String) -> Self {
        Self { http, token }
    }
}

#[async_trait]
impl DebridService for RealDebridService {
    fn service_id(&self) -> &'static str {
        "realdebrid"
    }
    fn supports_torrents(&self) -> bool {
        true
    }
    fn supports_usenet(&self) -> bool {
        false
    }

    async fn check_magnets(
        &self,
        hashes: &[String],
    ) -> Result<HashMap<String, DebridMagnetCheckResult>, ApiError> {
        let mut out = HashMap::new();
        for h in hashes {
            out.insert(
                h.to_lowercase(),
                DebridMagnetCheckResult {
                    hash: h.to_lowercase(),
                    cached: false,
                    files: Vec::new(),
                },
            );
        }
        Ok(out)
    }

    async fn resolve(
        &self,
        magnet_or_url: &str,
        file_idx: Option<u32>,
        _filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        let magnet = if magnet_or_url.starts_with("magnet:") {
            magnet_or_url.to_string()
        } else {
            format!("magnet:?xt=urn:btih:{magnet_or_url}")
        };
        let add_resp = self
            .http
            .post("https://api.real-debrid.com/rest/1.0/torrents/addMagnet")
            .bearer_auth(&self.token)
            .form(&[("magnet", magnet.as_str())])
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;

        if !add_resp.status().is_success() {
            return Err(ApiError::with_message(
                ErrorCode::UpstreamError,
                format!("Real-Debrid addMagnet failed: {}", add_resp.status()),
            ));
        }

        let added: serde_json::Value = add_resp
            .json()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let torrent_id = added
            .get("id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| ApiError::with_message(ErrorCode::UpstreamError, "Missing RD id"))?;

        let files_arg = file_idx
            .map(|i| (i + 1).to_string())
            .unwrap_or_else(|| "all".to_string());
        let _ = self
            .http
            .post(format!(
                "https://api.real-debrid.com/rest/1.0/torrents/selectFiles/{torrent_id}"
            ))
            .bearer_auth(&self.token)
            .form(&[("files", files_arg.as_str())])
            .send()
            .await;

        let info_resp = self
            .http
            .get(format!(
                "https://api.real-debrid.com/rest/1.0/torrents/info/{torrent_id}"
            ))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let info: serde_json::Value = info_resp
            .json()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;

        let first_link = info
            .get("links")
            .and_then(|l| l.as_array())
            .and_then(|a| a.first())
            .and_then(|v| v.as_str());

        let Some(link) = first_link else {
            return Ok(None);
        };

        let unrestrict = self
            .http
            .post("https://api.real-debrid.com/rest/1.0/unrestrict/link")
            .bearer_auth(&self.token)
            .form(&[("link", link)])
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let unrestrict_json: serde_json::Value = unrestrict
            .json()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        Ok(unrestrict_json
            .get("download")
            .and_then(|v| v.as_str())
            .map(String::from))
    }
}

pub struct TorBoxDebridService {
    http: reqwest::Client,
    token: String,
}

impl TorBoxDebridService {
    pub fn new(http: reqwest::Client, token: String) -> Self {
        Self { http, token }
    }
}

#[async_trait]
impl DebridService for TorBoxDebridService {
    fn service_id(&self) -> &'static str {
        "torbox"
    }
    fn supports_torrents(&self) -> bool {
        true
    }
    fn supports_usenet(&self) -> bool {
        true
    }

    async fn check_magnets(
        &self,
        hashes: &[String],
    ) -> Result<HashMap<String, DebridMagnetCheckResult>, ApiError> {
        let mut results = HashMap::new();
        if hashes.is_empty() {
            return Ok(results);
        }
        let joined = hashes.join(",");
        let url = format!(
            "https://api.torbox.app/v1/api/torrents/checkcached?hash={}&format=list&list_files=true",
            encode(&joined)
        );
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;

        if !resp.status().is_success() {
            return Ok(results);
        }
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        if let Some(arr) = json.get("data").and_then(|d| d.as_array()) {
            for item in arr {
                if let Some(hash) = item.get("hash").and_then(|h| h.as_str()) {
                    let files = item
                        .get("files")
                        .and_then(|f| f.as_array())
                        .map(|fa| {
                            fa.iter()
                                .enumerate()
                                .map(|(idx, f)| DebridFile {
                                    id: f.get("id").map(|v| v.to_string()),
                                    name: f
                                        .get("short_name")
                                        .or_else(|| f.get("name"))
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("file")
                                        .to_string(),
                                    size: f.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                                    index: Some(idx),
                                })
                                .collect()
                        })
                        .unwrap_or_default();
                    results.insert(
                        hash.to_lowercase(),
                        DebridMagnetCheckResult {
                            hash: hash.to_lowercase(),
                            cached: true,
                            files,
                        },
                    );
                }
            }
        }
        Ok(results)
    }

    async fn resolve(
        &self,
        magnet_or_url: &str,
        _file_idx: Option<u32>,
        _filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        let magnet = if magnet_or_url.starts_with("magnet:") {
            magnet_or_url.to_string()
        } else {
            format!("magnet:?xt=urn:btih:{magnet_or_url}")
        };
        let resp = self
            .http
            .post("https://api.torbox.app/v1/api/torrents/createtorrent")
            .bearer_auth(&self.token)
            .form(&[("magnet", magnet.as_str())])
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;

        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        let torrent_id = json
            .get("data")
            .and_then(|d| d.get("torrent_id"))
            .and_then(|v| v.as_u64());
        let Some(tid) = torrent_id else {
            return Ok(None);
        };
        Ok(Some(format!(
            "https://api.torbox.app/v1/api/torrents/requestdl?token={}&torrent_id={tid}&zip_link=false",
            encode(&self.token)
        )))
    }
}

pub struct GenericStoreDebridService {
    id: &'static str,
    http: reqwest::Client,
    token: String,
    stremthru_url: Option<String>,
}

impl GenericStoreDebridService {
    pub fn new(
        id: &'static str,
        http: reqwest::Client,
        token: String,
        stremthru_url: Option<String>,
    ) -> Self {
        Self {
            id,
            http,
            token,
            stremthru_url,
        }
    }
}

#[async_trait]
impl DebridService for GenericStoreDebridService {
    fn service_id(&self) -> &'static str {
        self.id
    }
    fn supports_torrents(&self) -> bool {
        true
    }
    fn supports_usenet(&self) -> bool {
        matches!(self.id, "offcloud" | "nzbdav" | "altmount" | "stremthru_newz" | "easynews")
    }

    async fn check_magnets(
        &self,
        hashes: &[String],
    ) -> Result<HashMap<String, DebridMagnetCheckResult>, ApiError> {
        let mut results = HashMap::new();
        let Some(ref base) = self.stremthru_url else {
            return Ok(results);
        };
        if hashes.is_empty() {
            return Ok(results);
        }
        let url = format!(
            "{}/v0/store/magnets/check?magnet={}",
            base.trim_end_matches('/'),
            encode(&hashes.join(","))
        );
        let resp = self
            .http
            .get(&url)
            .header("X-StremThru-Store-Name", self.id)
            .header("X-StremThru-Store-Authorization", format!("Bearer {}", self.token))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;

        if let Ok(json) = resp.json::<serde_json::Value>().await {
            if let Some(items) = json
                .get("data")
                .and_then(|d| d.get("items"))
                .and_then(|i| i.as_array())
            {
                for item in items {
                    if let Some(hash) = item.get("hash").and_then(|v| v.as_str()) {
                        let cached = item
                            .get("status")
                            .and_then(|v| v.as_str())
                            .map(|s| s == "cached")
                            .unwrap_or(false);
                        results.insert(
                            hash.to_lowercase(),
                            DebridMagnetCheckResult {
                                hash: hash.to_lowercase(),
                                cached,
                                files: Vec::new(),
                            },
                        );
                    }
                }
            }
        }
        Ok(results)
    }

    async fn resolve(
        &self,
        magnet_or_url: &str,
        _file_idx: Option<u32>,
        _filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        let Some(ref base) = self.stremthru_url else {
            return Ok(None);
        };
        let url = format!("{}/v0/store/magnets", base.trim_end_matches('/'));
        let resp = self
            .http
            .post(&url)
            .header("X-StremThru-Store-Name", self.id)
            .header("X-StremThru-Store-Authorization", format!("Bearer {}", self.token))
            .json(&serde_json::json!({ "magnet": magnet_or_url }))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        let link = json
            .get("data")
            .and_then(|d| d.get("files"))
            .and_then(|f| f.as_array())
            .and_then(|a| a.first())
            .and_then(|f| f.get("link"))
            .and_then(|v| v.as_str())
            .map(String::from);
        Ok(link)
    }
}

pub fn get_debrid_service(
    service_id: &str,
    token: String,
    http: reqwest::Client,
    stremthru_url: Option<String>,
) -> Option<Arc<dyn DebridService>> {
    let svc: Arc<dyn DebridService> = match service_id {
        "realdebrid" => Arc::new(RealDebridService::new(http, token)),
        "torbox" => Arc::new(TorBoxDebridService::new(http, token)),
        "alldebrid" => Arc::new(GenericStoreDebridService::new("alldebrid", http, token, stremthru_url)),
        "premiumize" => Arc::new(GenericStoreDebridService::new("premiumize", http, token, stremthru_url)),
        "debridlink" => Arc::new(GenericStoreDebridService::new("debridlink", http, token, stremthru_url)),
        "easydebrid" => Arc::new(GenericStoreDebridService::new("easydebrid", http, token, stremthru_url)),
        "debrider" => Arc::new(GenericStoreDebridService::new("debrider", http, token, stremthru_url)),
        "offcloud" => Arc::new(GenericStoreDebridService::new("offcloud", http, token, stremthru_url)),
        "pikpak" => Arc::new(GenericStoreDebridService::new("pikpak", http, token, stremthru_url)),
        "torrin" => Arc::new(GenericStoreDebridService::new("torrin", http, token, stremthru_url)),
        _ => return None,
    };
    Some(svc)
}

/// Converts eligible P2P streams into debrid streams using configured builtin-supported services.
pub async fn resolve_service_wrapped_streams(
    streams: Vec<ParsedStream>,
    _ctx: &StreamContext,
    user_data: &UserData,
    _addons: &[Addon],
    http: &reqwest::Client,
    stremthru_url: Option<String>,
) -> (Vec<ParsedStream>, bool) {
    let wrap_enabled = user_data
        .service_wrap
        .as_ref()
        .and_then(|sw| sw.enabled)
        .unwrap_or(false);
    if !wrap_enabled {
        return (streams, false);
    }

    let enabled_services: Vec<(String, String)> = user_data
        .services
        .as_ref()
        .map(|list| {
            list.iter()
                .filter(|s| s.enabled.unwrap_or(true))
                .filter_map(|s| {
                    s.credentials
                        .get("apiKey")
                        .and_then(|v| v.as_str())
                        .filter(|k| !k.is_empty())
                        .map(|k| (s.id.clone(), k.to_string()))
                })
                .collect()
        })
        .unwrap_or_default();

    if enabled_services.is_empty() {
        return (streams, false);
    }

    let p2p_hashes: Vec<String> = streams
        .iter()
        .filter(|s| s.stream_type == "p2p")
        .filter_map(|s| s.torrent.as_ref().and_then(|t| t.info_hash.clone()))
        .collect();

    if p2p_hashes.is_empty() {
        return (streams, false);
    }

    let mut checks_by_service = HashMap::new();
    for (svc_id, token) in &enabled_services {
        if let Some(svc) = get_debrid_service(svc_id, token.clone(), http.clone(), stremthru_url.clone())
        {
            if svc.supports_torrents() {
                if let Ok(map) = svc.check_magnets(&p2p_hashes).await {
                    checks_by_service.insert(svc_id.clone(), map);
                }
            }
        }
    }

    let mut out = Vec::with_capacity(streams.len());
    let mut has_new = false;

    for stream in streams {
        if stream.stream_type == "p2p" {
            if let Some(hash) = stream.torrent.as_ref().and_then(|t| t.info_hash.as_ref()) {
                let mut wrapped_any = false;
                for (svc_id, _) in &enabled_services {
                    let cached = checks_by_service
                        .get(svc_id)
                        .and_then(|m| m.get(&hash.to_lowercase()))
                        .map(|r| r.cached)
                        .unwrap_or(false);
                    let mut cloned = stream.clone();
                    cloned.id = format!("{}-{svc_id}", stream.id);
                    cloned.stream_type = "debrid".to_string();
                    cloned.service = Some(StreamServiceInfo {
                        id: svc_id.clone(),
                        cached,
                    });
                    out.push(cloned);
                    wrapped_any = true;
                    has_new = true;
                }
                if wrapped_any && stream.addon.service_wrapped == Some(true) {
                    continue;
                }
            }
        }
        out.push(stream);
    }

    (out, has_new)
}
