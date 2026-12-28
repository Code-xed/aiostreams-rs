use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use urlencoding::{decode, encode};

use crate::config::GLOBAL_CONFIG;
use crate::crypto::{
    decrypt_string, encrypt_string, from_url_safe_base64, is_encrypted, to_url_safe_base64,
};
use crate::error::{ApiError, ErrorCode};
use crate::models::{
    Addon, ParsedStream, ServiceConfig, StreamContext, StreamServiceInfo, UserData,
};

pub const PLAYBACK_PATH_PREFIX: &str = "/api/v1/debrid/playback/";

const VIDEO_EXTENSIONS: &[&str] = &[
    ".mkv", ".mp4", ".avi", ".mov", ".wmv", ".flv", ".webm", ".m4v", ".ts", ".m2ts", ".mpg",
    ".mpeg",
];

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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoreAuth {
    pub id: String,
    #[serde(default)]
    pub credentials: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum FileInfo {
    #[serde(rename = "torrent")]
    Torrent {
        hash: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        magnet: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        private_torrent: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        index: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        sources: Vec<String>,
    },
    #[serde(rename = "usenet")]
    Usenet {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        nzb: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        easynews_url: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hash: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        index: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<u64>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FallbackStreamEntry {
    pub store_auth: StoreAuth,
    pub file_info: FileInfo,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ParsedPlaybackUrl {
    pub store_auth: StoreAuth,
    pub fallback_key: Option<String>,
    pub file_info: FileInfo,
    pub metadata_id: String,
    pub filename: String,
}

#[derive(Debug, Clone)]
pub struct PlaybackUrlRequest<'a> {
    pub base_url: Option<&'a str>,
    pub store_auth: &'a StoreAuth,
    pub fallback_key: Option<&'a str>,
    pub file_info: &'a FileInfo,
    pub metadata_id: &'a str,
    pub filename: Option<&'a str>,
}

pub fn store_auth_from_service_config(svc: &ServiceConfig) -> Option<StoreAuth> {
    if !svc.enabled.unwrap_or(true) {
        return None;
    }
    let mut credentials = HashMap::new();
    for (k, v) in &svc.credentials {
        if let Some(s) = v.as_str() {
            if !s.is_empty() {
                credentials.insert(k.clone(), s.to_string());
            }
        }
    }
    if credentials.is_empty() {
        return None;
    }
    Some(StoreAuth {
        id: svc.id.clone(),
        credentials,
    })
}

pub fn encode_store_auth(store_auth: &StoreAuth) -> Result<String, ApiError> {
    let json = serde_json::to_string(store_auth)
        .map_err(|e| ApiError::with_message(ErrorCode::InternalServerError, e.to_string()))?;
    encrypt_string(&json, Some(&GLOBAL_CONFIG.secret_key))
}

pub fn decode_store_auth(encoded: &str) -> Result<StoreAuth, ApiError> {
    let decoded = decode(encoded)
        .map(|s| s.into_owned())
        .unwrap_or_else(|_| encoded.to_string());
    let json = if is_encrypted(&decoded) {
        decrypt_string(&decoded, Some(&GLOBAL_CONFIG.secret_key))?
    } else {
        let bytes = from_url_safe_base64(&decoded)?;
        String::from_utf8(bytes).map_err(|_| {
            ApiError::with_message(ErrorCode::BadRequest, "Invalid UTF-8 storeAuth payload")
        })?
    };
    serde_json::from_str(&json)
        .map_err(|e| ApiError::with_message(ErrorCode::BadRequest, format!("Invalid storeAuth: {e}")))
}

pub fn encode_file_info(file_info: &FileInfo) -> Result<String, ApiError> {
    let json = serde_json::to_vec(file_info)
        .map_err(|e| ApiError::with_message(ErrorCode::InternalServerError, e.to_string()))?;
    Ok(to_url_safe_base64(&json))
}

pub fn decode_file_info(encoded: &str) -> Result<FileInfo, ApiError> {
    let decoded = decode(encoded)
        .map(|s| s.into_owned())
        .unwrap_or_else(|_| encoded.to_string());
    let bytes = from_url_safe_base64(&decoded)?;
    serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::with_message(ErrorCode::BadRequest, format!("Invalid fileInfo: {e}")))
}

pub fn encode_fallback_key(entries: &[FallbackStreamEntry]) -> Result<String, ApiError> {
    let json = serde_json::to_string(entries)
        .map_err(|e| ApiError::with_message(ErrorCode::InternalServerError, e.to_string()))?;
    encrypt_string(&json, Some(&GLOBAL_CONFIG.secret_key))
}

pub fn decode_fallback_key(key: &str) -> Result<Vec<FallbackStreamEntry>, ApiError> {
    if key.is_empty() || key == "none" {
        return Ok(Vec::new());
    }
    let decoded = decode(key)
        .map(|s| s.into_owned())
        .unwrap_or_else(|_| key.to_string());
    let json = if is_encrypted(&decoded) {
        decrypt_string(&decoded, Some(&GLOBAL_CONFIG.secret_key))?
    } else {
        let bytes = from_url_safe_base64(&decoded)?;
        String::from_utf8(bytes)
            .map_err(|_| ApiError::with_message(ErrorCode::BadRequest, "Invalid fallbackKey"))?
    };
    serde_json::from_str(&json)
        .map_err(|e| ApiError::with_message(ErrorCode::BadRequest, format!("Invalid fallbackKey: {e}")))
}

pub fn generate_playback_url(req: PlaybackUrlRequest<'_>) -> Result<String, ApiError> {
    let base = req
        .base_url
        .unwrap_or(&GLOBAL_CONFIG.base_url)
        .trim_end_matches('/');
    let encoded_auth = encode_store_auth(req.store_auth)?;
    let encoded_file_info = encode_file_info(req.file_info)?;
    let fallback = req
        .fallback_key
        .filter(|s| !s.is_empty())
        .unwrap_or("none");
    let filename = req
        .filename
        .map(|f| f.trim())
        .filter(|f| !f.is_empty())
        .unwrap_or("video.mkv");

    Ok(format!(
        "{base}{PLAYBACK_PATH_PREFIX}{}/{}/{}/{}/{}",
        encode(&encoded_auth),
        encode(fallback),
        encode(&encoded_file_info),
        encode(req.metadata_id),
        encode(filename)
    ))
}

pub fn parse_playback_url(url: &str) -> Option<ParsedPlaybackUrl> {
    let idx = url.find(PLAYBACK_PATH_PREFIX)?;
    let tail = &url[idx + PLAYBACK_PATH_PREFIX.len()..];
    let parts: Vec<&str> = tail.split('/').collect();
    if parts.len() < 4 {
        return None;
    }
    let store_auth = decode_store_auth(parts[0]).ok()?;
    let fallback_key = if parts[1].is_empty() || parts[1] == "none" {
        None
    } else {
        Some(
            decode(parts[1])
                .map(|s| s.into_owned())
                .unwrap_or_else(|_| parts[1].to_string()),
        )
    };
    let file_info = decode_file_info(parts[2]).ok()?;
    let metadata_id = decode(parts[3])
        .map(|s| s.into_owned())
        .unwrap_or_else(|_| parts[3].to_string());
    let filename = parts
        .get(4)
        .map(|s| {
            decode(s)
                .map(|d| d.into_owned())
                .unwrap_or_else(|_| (*s).to_string())
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "video.mkv".to_string());

    Some(ParsedPlaybackUrl {
        store_auth,
        fallback_key,
        file_info,
        metadata_id,
        filename,
    })
}

fn is_video_filename(name: &str) -> bool {
    let lower = name.to_lowercase();
    VIDEO_EXTENSIONS.iter().any(|ext| lower.ends_with(ext))
}

fn pick_best_file_index(
    files: &[(Option<String>, u64)],
    file_idx: Option<u32>,
    filename: Option<&str>,
) -> Option<usize> {
    if files.is_empty() {
        return None;
    }
    if let Some(idx) = file_idx {
        if (idx as usize) < files.len() {
            return Some(idx as usize);
        }
    }
    if let Some(target_name) = filename {
        let lower_target = target_name.to_lowercase();
        if let Some((i, _)) = files.iter().enumerate().find(|(_, (name, _))| {
            name.as_deref()
                .map(|n| n.to_lowercase().contains(&lower_target) || lower_target.contains(&n.to_lowercase()))
                .unwrap_or(false)
        }) {
            return Some(i);
        }
    }
    // Prefer largest video file, fallback to largest file overall
    if let Some((i, _)) = files
        .iter()
        .enumerate()
        .filter(|(_, (name, _))| name.as_deref().map(is_video_filename).unwrap_or(false))
        .max_by_key(|(_, (_, size))| *size)
    {
        return Some(i);
    }
    files
        .iter()
        .enumerate()
        .max_by_key(|(_, (_, size))| *size)
        .map(|(i, _)| i)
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
    stremthru_url: Option<String>,
}

impl RealDebridService {
    pub fn new(http: reqwest::Client, token: String, stremthru_url: Option<String>) -> Self {
        Self {
            http,
            token,
            stremthru_url,
        }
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
        if let Some(ref base) = self.stremthru_url {
            return check_via_stremthru(&self.http, base, "realdebrid", &self.token, hashes).await;
        }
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
        filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        let magnet = normalize_magnet(magnet_or_url);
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

        let pre_info = self
            .http
            .get(format!(
                "https://api.real-debrid.com/rest/1.0/torrents/info/{torrent_id}"
            ))
            .bearer_auth(&self.token)
            .send()
            .await
            .ok();

        let mut selected_file_arg = file_idx.map(|i| (i + 1).to_string());
        if selected_file_arg.is_none() {
            if let Some(resp) = pre_info {
                if let Ok(json) = resp.json::<serde_json::Value>().await {
                    if let Some(files) = json.get("files").and_then(|v| v.as_array()) {
                        let candidates: Vec<(Option<String>, u64)> = files
                            .iter()
                            .map(|f| {
                                (
                                    f.get("path").and_then(|p| p.as_str()).map(String::from),
                                    f.get("bytes").and_then(|b| b.as_u64()).unwrap_or(0),
                                )
                            })
                            .collect();
                        if let Some(best) = pick_best_file_index(&candidates, None, filename) {
                            if let Some(rd_file_id) =
                                files.get(best).and_then(|f| f.get("id")).and_then(|id| id.as_u64())
                            {
                                selected_file_arg = Some(rd_file_id.to_string());
                            }
                        }
                    }
                }
            }
        }

        let files_arg = selected_file_arg.unwrap_or_else(|| "all".to_string());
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

    async fn list_library(&self) -> Result<Vec<LibraryItem>, ApiError> {
        let mut items = Vec::new();
        if let Ok(resp) = self
            .http
            .get("https://api.real-debrid.com/rest/1.0/torrents?limit=100")
            .bearer_auth(&self.token)
            .send()
            .await
        {
            if let Ok(arr) = resp.json::<Vec<serde_json::Value>>().await {
                for t in arr {
                    items.push(LibraryItem {
                        id: t
                            .get("id")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string(),
                        name: t
                            .get("filename")
                            .and_then(|v| v.as_str())
                            .unwrap_or("Unknown")
                            .to_string(),
                        size: t.get("bytes").and_then(|v| v.as_u64()),
                        url: t
                            .get("links")
                            .and_then(|v| v.as_array())
                            .and_then(|a| a.first())
                            .and_then(|v| v.as_str())
                            .map(String::from),
                        info_hash: t.get("hash").and_then(|v| v.as_str()).map(String::from),
                    });
                }
            }
        }
        Ok(items)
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

    pub async fn check_usenet(
        &self,
        hashes: &[String],
    ) -> Result<HashMap<String, DebridMagnetCheckResult>, ApiError> {
        let mut results = HashMap::new();
        if hashes.is_empty() {
            return Ok(results);
        }
        let url = format!(
            "https://api.torbox.app/v1/api/usenet/checkcached?hash={}&format=list",
            encode(&hashes.join(","))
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
                    results.insert(
                        hash.to_lowercase(),
                        DebridMagnetCheckResult {
                            hash: hash.to_lowercase(),
                            cached: true,
                            files: Vec::new(),
                        },
                    );
                }
            }
        }
        Ok(results)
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
        let url = format!(
            "https://api.torbox.app/v1/api/torrents/checkcached?hash={}&format=list&list_files=true",
            encode(&hashes.join(","))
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
        file_idx: Option<u32>,
        _filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        if magnet_or_url.starts_with("http://") || magnet_or_url.starts_with("https://") {
            // Usenet NZB download creation
            let resp = self
                .http
                .post("https://api.torbox.app/v1/api/usenet/createusenetdownload")
                .bearer_auth(&self.token)
                .form(&[("link", magnet_or_url)])
                .send()
                .await
                .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
            let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
            let usenet_id = json
                .get("data")
                .and_then(|d| d.get("usenetdownload_id").or_else(|| d.get("usenet_id")))
                .and_then(|v| v.as_u64());
            let Some(uid) = usenet_id else {
                return Ok(None);
            };
            let file_q = file_idx.map(|i| format!("&file_id={i}")).unwrap_or_default();
            return Ok(Some(format!(
                "https://api.torbox.app/v1/api/usenet/requestdl?token={}&usenet_id={uid}{file_q}&zip_link=false",
                encode(&self.token)
            )));
        }

        let magnet = normalize_magnet(magnet_or_url);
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
        let file_q = file_idx.map(|i| format!("&file_id={i}")).unwrap_or_default();
        Ok(Some(format!(
            "https://api.torbox.app/v1/api/torrents/requestdl?token={}&torrent_id={tid}{file_q}&zip_link=false",
            encode(&self.token)
        )))
    }

    async fn list_library(&self) -> Result<Vec<LibraryItem>, ApiError> {
        let mut out = Vec::new();
        if let Ok(resp) = self
            .http
            .get("https://api.torbox.app/v1/api/torrents/mylist?bypass_cache=true")
            .bearer_auth(&self.token)
            .send()
            .await
        {
            if let Ok(json) = resp.json::<serde_json::Value>().await {
                if let Some(arr) = json.get("data").and_then(|d| d.as_array()) {
                    for t in arr {
                        let tid = t.get("id").and_then(|v| v.as_u64()).unwrap_or(0);
                        out.push(LibraryItem {
                            id: tid.to_string(),
                            name: t
                                .get("name")
                                .and_then(|v| v.as_str())
                                .unwrap_or("TorBox Item")
                                .to_string(),
                            size: t.get("size").and_then(|v| v.as_u64()),
                            url: Some(format!(
                                "https://api.torbox.app/v1/api/torrents/requestdl?token={}&torrent_id={tid}&zip_link=false",
                                encode(&self.token)
                            )),
                            info_hash: t.get("hash").and_then(|v| v.as_str()).map(String::from),
                        });
                    }
                }
            }
        }
        Ok(out)
    }
}

pub struct AllDebridService {
    http: reqwest::Client,
    token: String,
    stremthru_url: Option<String>,
}

impl AllDebridService {
    pub fn new(http: reqwest::Client, token: String, stremthru_url: Option<String>) -> Self {
        Self {
            http,
            token,
            stremthru_url,
        }
    }
}

#[async_trait]
impl DebridService for AllDebridService {
    fn service_id(&self) -> &'static str {
        "alldebrid"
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
        if let Some(ref base) = self.stremthru_url {
            return check_via_stremthru(&self.http, base, "alldebrid", &self.token, hashes).await;
        }
        let mut results = HashMap::new();
        if hashes.is_empty() {
            return Ok(results);
        }
        let params: String = hashes
            .iter()
            .map(|h| format!("&magnets[]={}", encode(h)))
            .collect();
        let url = format!(
            "https://api.alldebrid.com/v4/magnet/instant?agent=AIOStreams&apikey={}{params}",
            encode(&self.token)
        );
        if let Ok(resp) = self.http.get(&url).send().await {
            if let Ok(json) = resp.json::<serde_json::Value>().await {
                if let Some(magnets) = json
                    .get("data")
                    .and_then(|d| d.get("magnets"))
                    .and_then(|m| m.as_array())
                {
                    for item in magnets {
                        if let Some(hash) = item.get("hash").and_then(|v| v.as_str()) {
                            let cached = item
                                .get("instant")
                                .and_then(|v| v.as_bool())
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
        }
        Ok(results)
    }

    async fn resolve(
        &self,
        magnet_or_url: &str,
        file_idx: Option<u32>,
        filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        let magnet = normalize_magnet(magnet_or_url);
        let upload_url = format!(
            "https://api.alldebrid.com/v4/magnet/upload?agent=AIOStreams&apikey={}",
            encode(&self.token)
        );
        let resp = self
            .http
            .post(&upload_url)
            .form(&[("magnets[]", magnet.as_str())])
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        let magnet_id = json
            .get("data")
            .and_then(|d| d.get("magnets"))
            .and_then(|m| m.as_array())
            .and_then(|a| a.first())
            .and_then(|m| m.get("id"))
            .and_then(|id| id.as_u64());
        let Some(mid) = magnet_id else {
            return Ok(None);
        };

        let status_url = format!(
            "https://api.alldebrid.com/v4.1/magnet/status?agent=AIOStreams&apikey={}&id={mid}",
            encode(&self.token)
        );
        let status_resp = self
            .http
            .get(&status_url)
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let status_json: serde_json::Value =
            status_resp.json().await.unwrap_or(serde_json::Value::Null);
        let links = status_json
            .get("data")
            .and_then(|d| d.get("magnets"))
            .and_then(|m| m.get("links").or_else(|| m.as_array().and_then(|a| a.first()).and_then(|x| x.get("links"))))
            .and_then(|l| l.as_array())
            .cloned()
            .unwrap_or_default();

        if links.is_empty() {
            return Ok(None);
        }

        let candidates: Vec<(Option<String>, u64)> = links
            .iter()
            .map(|l| {
                (
                    l.get("filename").and_then(|v| v.as_str()).map(String::from),
                    l.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                )
            })
            .collect();
        let best_idx = pick_best_file_index(&candidates, file_idx, filename).unwrap_or(0);
        let Some(raw_link) = links[best_idx].get("link").and_then(|v| v.as_str()) else {
            return Ok(None);
        };

        let unlock_url = format!(
            "https://api.alldebrid.com/v4/link/unlock?agent=AIOStreams&apikey={}&link={}",
            encode(&self.token),
            encode(raw_link)
        );
        let unlock_resp = self
            .http
            .get(&unlock_url)
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let unlock_json: serde_json::Value =
            unlock_resp.json().await.unwrap_or(serde_json::Value::Null);
        Ok(unlock_json
            .get("data")
            .and_then(|d| d.get("link"))
            .and_then(|v| v.as_str())
            .map(String::from))
    }

    async fn list_library(&self) -> Result<Vec<LibraryItem>, ApiError> {
        let mut items = Vec::new();
        let url = format!(
            "https://api.alldebrid.com/v4/magnet/status?agent=AIOStreams&apikey={}&status=ready",
            encode(&self.token)
        );
        if let Ok(resp) = self.http.get(&url).send().await {
            if let Ok(json) = resp.json::<serde_json::Value>().await {
                if let Some(arr) = json
                    .get("data")
                    .and_then(|d| d.get("magnets"))
                    .and_then(|m| m.as_array())
                {
                    for m in arr {
                        items.push(LibraryItem {
                            id: m
                                .get("id")
                                .and_then(|v| v.as_u64())
                                .map(|n| n.to_string())
                                .unwrap_or_default(),
                            name: m
                                .get("filename")
                                .and_then(|v| v.as_str())
                                .unwrap_or("AllDebrid Magnet")
                                .to_string(),
                            size: m.get("size").and_then(|v| v.as_u64()),
                            url: None,
                            info_hash: m.get("hash").and_then(|v| v.as_str()).map(String::from),
                        });
                    }
                }
            }
        }
        Ok(items)
    }
}

pub struct PremiumizeService {
    http: reqwest::Client,
    token: String,
}

impl PremiumizeService {
    pub fn new(http: reqwest::Client, token: String) -> Self {
        Self { http, token }
    }
}

#[async_trait]
impl DebridService for PremiumizeService {
    fn service_id(&self) -> &'static str {
        "premiumize"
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
        let url = format!(
            "https://www.premiumize.me/api/cache/check?apikey={}",
            encode(&self.token)
        );
        let form: Vec<(&str, String)> = hashes
            .iter()
            .map(|h| ("items[]", normalize_magnet(h)))
            .collect();
        let resp = self
            .http
            .post(&url)
            .form(&form)
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        if let Some(arr) = json.get("response").and_then(|v| v.as_array()) {
            for (i, h) in hashes.iter().enumerate() {
                let cached = arr.get(i).and_then(|v| v.as_bool()).unwrap_or(false);
                results.insert(
                    h.to_lowercase(),
                    DebridMagnetCheckResult {
                        hash: h.to_lowercase(),
                        cached,
                        files: Vec::new(),
                    },
                );
            }
        }
        Ok(results)
    }

    async fn resolve(
        &self,
        magnet_or_url: &str,
        file_idx: Option<u32>,
        filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        let src = if magnet_or_url.starts_with("http://") || magnet_or_url.starts_with("https://") {
            magnet_or_url.to_string()
        } else {
            normalize_magnet(magnet_or_url)
        };
        let url = format!(
            "https://www.premiumize.me/api/transfer/directdl?apikey={}",
            encode(&self.token)
        );
        let resp = self
            .http
            .post(&url)
            .form(&[("src", src.as_str())])
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        let content = json
            .get("content")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        if content.is_empty() {
            return Ok(json
                .get("location")
                .and_then(|v| v.as_str())
                .map(String::from));
        }
        let candidates: Vec<(Option<String>, u64)> = content
            .iter()
            .map(|c| {
                (
                    c.get("path").and_then(|v| v.as_str()).map(String::from),
                    c.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                )
            })
            .collect();
        let idx = pick_best_file_index(&candidates, file_idx, filename).unwrap_or(0);
        Ok(content[idx]
            .get("link")
            .or_else(|| content[idx].get("stream_link"))
            .and_then(|v| v.as_str())
            .map(String::from))
    }

    async fn list_library(&self) -> Result<Vec<LibraryItem>, ApiError> {
        let mut items = Vec::new();
        let url = format!(
            "https://www.premiumize.me/api/item/listall?apikey={}",
            encode(&self.token)
        );
        if let Ok(resp) = self.http.get(&url).send().await {
            if let Ok(json) = resp.json::<serde_json::Value>().await {
                if let Some(arr) = json.get("files").and_then(|f| f.as_array()) {
                    for f in arr {
                        items.push(LibraryItem {
                            id: f
                                .get("id")
                                .and_then(|v| v.as_str())
                                .unwrap_or_default()
                                .to_string(),
                            name: f
                                .get("name")
                                .and_then(|v| v.as_str())
                                .unwrap_or("PM File")
                                .to_string(),
                            size: f.get("size").and_then(|v| v.as_u64()),
                            url: None,
                            info_hash: None,
                        });
                    }
                }
            }
        }
        Ok(items)
    }
}

pub struct DebridLinkService {
    http: reqwest::Client,
    token: String,
}

impl DebridLinkService {
    pub fn new(http: reqwest::Client, token: String) -> Self {
        Self { http, token }
    }
}

#[async_trait]
impl DebridService for DebridLinkService {
    fn service_id(&self) -> &'static str {
        "debridlink"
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
        let mut results = HashMap::new();
        if hashes.is_empty() {
            return Ok(results);
        }
        let url = format!(
            "https://debrid-link.com/api/v2/seedbox/cached?url={}",
            encode(&hashes.join(","))
        );
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        if let Some(map) = json.get("value").and_then(|v| v.as_object()) {
            for (hash, entry) in map {
                let files = entry
                    .get("files")
                    .and_then(|f| f.as_array())
                    .map(|arr| {
                        arr.iter()
                            .enumerate()
                            .map(|(i, f)| DebridFile {
                                id: f.get("id").and_then(|v| v.as_str()).map(String::from),
                                name: f
                                    .get("name")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("file")
                                    .to_string(),
                                size: f.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                                index: Some(i),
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
        Ok(results)
    }

    async fn resolve(
        &self,
        magnet_or_url: &str,
        file_idx: Option<u32>,
        filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        let magnet = normalize_magnet(magnet_or_url);
        let resp = self
            .http
            .post("https://debrid-link.com/api/v2/seedbox/add")
            .bearer_auth(&self.token)
            .json(&serde_json::json!({ "url": magnet, "async": false }))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        let files = json
            .get("value")
            .and_then(|v| v.get("files"))
            .and_then(|f| f.as_array())
            .cloned()
            .unwrap_or_default();
        if files.is_empty() {
            return Ok(None);
        }
        let candidates: Vec<(Option<String>, u64)> = files
            .iter()
            .map(|f| {
                (
                    f.get("name").and_then(|v| v.as_str()).map(String::from),
                    f.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                )
            })
            .collect();
        let idx = pick_best_file_index(&candidates, file_idx, filename).unwrap_or(0);
        Ok(files[idx]
            .get("downloadUrl")
            .and_then(|v| v.as_str())
            .map(String::from))
    }
}

pub struct EasyDebridService {
    http: reqwest::Client,
    token: String,
    base_url: &'static str,
    id: &'static str,
}

impl EasyDebridService {
    pub fn easydebrid(http: reqwest::Client, token: String) -> Self {
        Self {
            http,
            token,
            base_url: "https://easydebrid.com/api/v1",
            id: "easydebrid",
        }
    }

    pub fn debrider(http: reqwest::Client, token: String) -> Self {
        Self {
            http,
            token,
            base_url: "https://debrider.app/api/v1",
            id: "debrider",
        }
    }
}

#[async_trait]
impl DebridService for EasyDebridService {
    fn service_id(&self) -> &'static str {
        self.id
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
        let mut results = HashMap::new();
        if hashes.is_empty() {
            return Ok(results);
        }
        let magnets: Vec<String> = hashes.iter().map(|h| normalize_magnet(h)).collect();
        let resp = self
            .http
            .post(format!("{}/link/lookup", self.base_url))
            .bearer_auth(&self.token)
            .json(&serde_json::json!({ "urls": magnets }))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        if let Some(arr) = json.get("cached").and_then(|v| v.as_array()) {
            for (i, h) in hashes.iter().enumerate() {
                let cached = arr.get(i).and_then(|v| v.as_bool()).unwrap_or(false);
                results.insert(
                    h.to_lowercase(),
                    DebridMagnetCheckResult {
                        hash: h.to_lowercase(),
                        cached,
                        files: Vec::new(),
                    },
                );
            }
        }
        Ok(results)
    }

    async fn resolve(
        &self,
        magnet_or_url: &str,
        file_idx: Option<u32>,
        filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        let magnet = normalize_magnet(magnet_or_url);
        let resp = self
            .http
            .post(format!("{}/link/generate", self.base_url))
            .bearer_auth(&self.token)
            .json(&serde_json::json!({ "url": magnet }))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        let files = json
            .get("files")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        if files.is_empty() {
            return Ok(None);
        }
        let candidates: Vec<(Option<String>, u64)> = files
            .iter()
            .map(|f| {
                (
                    f.get("filename").and_then(|v| v.as_str()).map(String::from),
                    f.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                )
            })
            .collect();
        let idx = pick_best_file_index(&candidates, file_idx, filename).unwrap_or(0);
        Ok(files[idx]
            .get("url")
            .and_then(|v| v.as_str())
            .map(String::from))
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
        matches!(
            self.id,
            "offcloud" | "nzbdav" | "altmount" | "stremthru_newz" | "easynews"
        )
    }

    async fn check_magnets(
        &self,
        hashes: &[String],
    ) -> Result<HashMap<String, DebridMagnetCheckResult>, ApiError> {
        let Some(ref base) = self.stremthru_url else {
            return Ok(HashMap::new());
        };
        check_via_stremthru(&self.http, base, self.id, &self.token, hashes).await
    }

    async fn resolve(
        &self,
        magnet_or_url: &str,
        file_idx: Option<u32>,
        filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        let Some(ref base) = self.stremthru_url else {
            return Ok(None);
        };
        let is_nzb = magnet_or_url.starts_with("http://") || magnet_or_url.starts_with("https://");
        let endpoint = if is_nzb && self.supports_usenet() {
            format!("{}/v0/store/newz", base.trim_end_matches('/'))
        } else {
            format!("{}/v0/store/magnets", base.trim_end_matches('/'))
        };
        let body = if is_nzb && self.supports_usenet() {
            serde_json::json!({ "link": magnet_or_url })
        } else {
            serde_json::json!({ "magnet": normalize_magnet(magnet_or_url) })
        };
        let resp = self
            .http
            .post(&endpoint)
            .header("X-StremThru-Store-Name", self.id)
            .header(
                "X-StremThru-Store-Authorization",
                format!("Bearer {}", self.token),
            )
            .json(&body)
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        let files = json
            .get("data")
            .and_then(|d| d.get("files"))
            .and_then(|f| f.as_array())
            .cloned()
            .unwrap_or_default();
        if files.is_empty() {
            return Ok(None);
        }
        let candidates: Vec<(Option<String>, u64)> = files
            .iter()
            .map(|f| {
                (
                    f.get("name").and_then(|v| v.as_str()).map(String::from),
                    f.get("size").and_then(|v| v.as_u64()).unwrap_or(0),
                )
            })
            .collect();
        let idx = pick_best_file_index(&candidates, file_idx, filename).unwrap_or(0);
        Ok(files[idx]
            .get("link")
            .and_then(|v| v.as_str())
            .map(String::from))
    }
}

pub struct SabnzbdWebdavService {
    id: &'static str,
    http: reqwest::Client,
    api_url: String,
    api_key: String,
    webdav_url: Option<String>,
}

impl SabnzbdWebdavService {
    pub fn from_token(id: &'static str, http: reqwest::Client, token: String) -> Self {
        if let Ok(creds) = serde_json::from_str::<HashMap<String, String>>(&token) {
            return Self {
                id,
                http,
                api_url: creds
                    .get("url")
                    .or_else(|| creds.get("apiUrl"))
                    .cloned()
                    .unwrap_or_default(),
                api_key: creds.get("apiKey").cloned().unwrap_or_default(),
                webdav_url: creds.get("webdavUrl").cloned(),
            };
        }
        Self {
            id,
            http,
            api_url: String::new(),
            api_key: token,
            webdav_url: None,
        }
    }
}

#[async_trait]
impl DebridService for SabnzbdWebdavService {
    fn service_id(&self) -> &'static str {
        self.id
    }
    fn supports_torrents(&self) -> bool {
        false
    }
    fn supports_usenet(&self) -> bool {
        true
    }

    async fn check_magnets(
        &self,
        _hashes: &[String],
    ) -> Result<HashMap<String, DebridMagnetCheckResult>, ApiError> {
        Ok(HashMap::new())
    }

    async fn resolve(
        &self,
        magnet_or_url: &str,
        _file_idx: Option<u32>,
        filename: Option<&str>,
    ) -> Result<Option<String>, ApiError> {
        if self.api_url.is_empty() {
            return Ok(None);
        }
        let add_url = format!(
            "{}/api?mode=addurl&name={}&apikey={}&output=json",
            self.api_url.trim_end_matches('/'),
            encode(magnet_or_url),
            encode(&self.api_key)
        );
        let resp = self
            .http
            .get(&add_url)
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        let ok = json.get("status").and_then(|v| v.as_bool()).unwrap_or(false);
        if !ok {
            return Ok(None);
        }
        if let Some(ref dav) = self.webdav_url {
            let name = filename.unwrap_or("video.mkv");
            return Ok(Some(format!(
                "{}/{}",
                dav.trim_end_matches('/'),
                encode(name)
            )));
        }
        Ok(None)
    }
}

async fn check_via_stremthru(
    http: &reqwest::Client,
    base: &str,
    store_id: &str,
    token: &str,
    hashes: &[String],
) -> Result<HashMap<String, DebridMagnetCheckResult>, ApiError> {
    let mut results = HashMap::new();
    if hashes.is_empty() {
        return Ok(results);
    }
    let url = format!(
        "{}/v0/store/magnets/check?magnet={}",
        base.trim_end_matches('/'),
        encode(&hashes.join(","))
    );
    let resp = http
        .get(&url)
        .header("X-StremThru-Store-Name", store_id)
        .header("X-StremThru-Store-Authorization", format!("Bearer {token}"))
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
                    let mut parsed_files = Vec::new();
                    if let Some(arr) = item.get("files").and_then(|v| v.as_array()) {
                        for (idx, f) in arr.iter().enumerate() {
                            let name = f
                                .get("path")
                                .or_else(|| f.get("name"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let sz = f.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
                            if let Some(mi) = f.get("media_info").filter(|v| !v.is_null()) {
                                crate::media_info::MEDIA_INFO_PROBER.record_stremthru_file(
                                    hash,
                                    &name,
                                    (sz > 0).then_some(sz),
                                    mi,
                                );
                            }
                            parsed_files.push(DebridFile {
                                id: f.get("id").and_then(|v| v.as_str()).map(str::to_string),
                                name,
                                size: sz,
                                index: f
                                    .get("index")
                                    .and_then(|v| v.as_u64())
                                    .map(|n| n as usize)
                                    .or(Some(idx)),
                            });
                        }
                    }
                    results.insert(
                        hash.to_lowercase(),
                        DebridMagnetCheckResult {
                            hash: hash.to_lowercase(),
                            cached,
                            files: parsed_files,
                        },
                    );
                }
            }
        }
    }
    Ok(results)
}

fn normalize_magnet(magnet_or_hash: &str) -> String {
    if magnet_or_hash.starts_with("magnet:") {
        magnet_or_hash.to_string()
    } else {
        format!("magnet:?xt=urn:btih:{magnet_or_hash}")
    }
}

pub fn get_debrid_service(
    service_id: &str,
    token: String,
    http: reqwest::Client,
    stremthru_url: Option<String>,
) -> Option<Arc<dyn DebridService>> {
    let svc: Arc<dyn DebridService> = match service_id {
        "realdebrid" => Arc::new(RealDebridService::new(http, token, stremthru_url)),
        "torbox" => Arc::new(TorBoxDebridService::new(http, token)),
        "alldebrid" => Arc::new(AllDebridService::new(http, token, stremthru_url)),
        "premiumize" => Arc::new(PremiumizeService::new(http, token)),
        "debridlink" => Arc::new(DebridLinkService::new(http, token)),
        "easydebrid" => Arc::new(EasyDebridService::easydebrid(http, token)),
        "debrider" => {
            if stremthru_url.is_some() {
                Arc::new(GenericStoreDebridService::new(
                    "debrider",
                    http,
                    token,
                    stremthru_url,
                ))
            } else {
                Arc::new(EasyDebridService::debrider(http, token))
            }
        }
        "nzbdav" => Arc::new(SabnzbdWebdavService::from_token("nzbdav", http, token)),
        "altmount" => Arc::new(SabnzbdWebdavService::from_token("altmount", http, token)),
        "offcloud" => Arc::new(GenericStoreDebridService::new(
            "offcloud",
            http,
            token,
            stremthru_url,
        )),
        "pikpak" => Arc::new(GenericStoreDebridService::new(
            "pikpak",
            http,
            token,
            stremthru_url,
        )),
        "torrin" => Arc::new(GenericStoreDebridService::new(
            "torrin",
            http,
            token,
            stremthru_url,
        )),
        "stremthru_newz" => Arc::new(GenericStoreDebridService::new(
            "stremthru_newz",
            http,
            token,
            stremthru_url,
        )),
        _ => return None,
    };
    Some(svc)
}

pub fn token_from_store_auth(auth: &StoreAuth) -> Option<String> {
    if auth.id == "nzbdav" || auth.id == "altmount" {
        return serde_json::to_string(&auth.credentials).ok();
    }
    auth.credentials
        .get("apiKey")
        .or_else(|| auth.credentials.get("token"))
        .or_else(|| auth.credentials.get("key"))
        .cloned()
        .filter(|s| !s.is_empty())
}

pub async fn resolve_playback_target(
    http: &reqwest::Client,
    store_auth: &StoreAuth,
    file_info: &FileInfo,
    stremthru_url: Option<String>,
) -> Result<String, ApiError> {
    match file_info {
        FileInfo::Usenet {
            easynews_url: Some(direct),
            ..
        } if !direct.is_empty() => Ok(direct.clone()),
        FileInfo::Torrent {
            hash,
            magnet,
            index,
            filename,
            sources,
            ..
        } => {
            let token = token_from_store_auth(store_auth).ok_or_else(|| {
                ApiError::with_message(ErrorCode::Unauthorized, "Missing service API credentials")
            })?;
            let svc = get_debrid_service(&store_auth.id, token, http.clone(), stremthru_url)
                .ok_or_else(|| {
                    ApiError::with_message(
                        ErrorCode::BadRequest,
                        format!("Unsupported debrid service: {}", store_auth.id),
                    )
                })?;
            let mut magnet_uri = magnet
                .as_deref()
                .map(|m| m.to_string())
                .unwrap_or_else(|| format!("magnet:?xt=urn:btih:{hash}"));
            if !sources.is_empty() && !magnet_uri.contains("&tr=") {
                for tr in sources.iter().take(5) {
                    magnet_uri.push_str("&tr=");
                    magnet_uri.push_str(&encode(tr));
                }
            }
            svc.resolve(&magnet_uri, *index, filename.as_deref())
                .await?
                .ok_or_else(|| {
                    ApiError::with_message(
                        ErrorCode::NotFound,
                        "Debrid store returned no downloadable playback URL",
                    )
                })
        }
        FileInfo::Usenet {
            nzb: Some(nzb_url),
            index,
            filename,
            ..
        } => {
            let token = token_from_store_auth(store_auth).ok_or_else(|| {
                ApiError::with_message(ErrorCode::Unauthorized, "Missing service API credentials")
            })?;
            let svc = get_debrid_service(&store_auth.id, token, http.clone(), stremthru_url)
                .ok_or_else(|| {
                    ApiError::with_message(
                        ErrorCode::BadRequest,
                        format!("Unsupported usenet store: {}", store_auth.id),
                    )
                })?;
            svc.resolve(nzb_url, *index, filename.as_deref())
                .await?
                .ok_or_else(|| {
                    ApiError::with_message(
                        ErrorCode::NotFound,
                        "Usenet store returned no downloadable playback URL",
                    )
                })
        }
        _ => Err(ApiError::with_message(
            ErrorCode::BadRequest,
            "Invalid fileInfo for playback resolution",
        )),
    }
}

/// Converts eligible P2P streams into debrid streams using configured builtin-supported services.
pub async fn resolve_service_wrapped_streams(
    streams: Vec<ParsedStream>,
    ctx: &StreamContext,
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

    let enabled_services: Vec<(StoreAuth, String)> = user_data
        .services
        .as_ref()
        .map(|list| {
            list.iter()
                .filter_map(|s| {
                    let auth = store_auth_from_service_config(s)?;
                    let token = token_from_store_auth(&auth)?;
                    Some((auth, token))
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
    for (auth, token) in &enabled_services {
        if let Some(svc) = get_debrid_service(&auth.id, token.clone(), http.clone(), stremthru_url.clone())
        {
            if svc.supports_torrents() {
                if let Ok(map) = svc.check_magnets(&p2p_hashes).await {
                    checks_by_service.insert(auth.id.clone(), map);
                }
            }
        }
    }

    let mut out = Vec::with_capacity(streams.len());
    let mut has_new = false;

    for stream in streams {
        if stream.stream_type == "p2p" {
            if let Some(torrent) = stream.torrent.as_ref() {
                if let Some(hash) = torrent.info_hash.as_ref() {
                    let mut wrapped_any = false;
                    for (auth, _) in &enabled_services {
                        let cached = checks_by_service
                            .get(&auth.id)
                            .and_then(|m| m.get(&hash.to_lowercase()))
                            .map(|r| r.cached)
                            .unwrap_or(false);
                        let file_info = FileInfo::Torrent {
                            hash: hash.to_lowercase(),
                            magnet: None,
                            private_torrent: torrent.private,
                            index: torrent.file_idx,
                            filename: stream.filename.clone(),
                            size: stream.size,
                            sources: torrent.sources.clone().unwrap_or_default(),
                        };
                        let playback_url = generate_playback_url(PlaybackUrlRequest {
                            base_url: None,
                            store_auth: auth,
                            fallback_key: None,
                            file_info: &file_info,
                            metadata_id: &ctx.id,
                            filename: stream.filename.as_deref(),
                        })
                        .ok();

                        let mut cloned = stream.clone();
                        cloned.id = format!("{}-{}", stream.id, auth.id);
                        cloned.stream_type = "debrid".to_string();
                        cloned.url = playback_url;
                        cloned.service = Some(StreamServiceInfo {
                            id: auth.id.clone(),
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
        }
        out.push(stream);
    }

    (out, has_new)
}
