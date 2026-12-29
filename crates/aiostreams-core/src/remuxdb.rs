use once_cell::sync::Lazy;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;
use urlencoding::encode;

use crate::cache::BoundedCache;
use crate::media_info::{apply_record_to_stream, configured_backfill_sources, MEDIA_INFO_PROBER};
use crate::models::{ParsedStream, StreamContext};

const DEFAULT_REMUXDB_URL: &str = "https://remuxdb.1632022.xyz";
static VERSION_CACHE: Lazy<BoundedCache<String, Vec<MediaProbeVersion>>> =
    Lazy::new(|| BoundedCache::new(4096));

#[derive(Debug, Clone, Deserialize)]
pub struct ProbeSource {
    pub kind: String,
    pub filename: Option<String>,
    pub indexer: Option<String>,
    pub indexer_guid: Option<String>,
    pub torrent_info_hash: Option<String>,
    pub torrent_file_idx: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TrackDetail {
    pub kind: String,
    pub idx: i64,
    #[serde(default)]
    pub is_default: bool,
    #[serde(default)]
    pub is_forced: bool,
    #[serde(default)]
    pub is_hearing_impaired: bool,
    #[serde(default)]
    pub hdr10_plus_present: bool,
    pub codec: Option<String>,
    pub language: Option<String>,
    pub title: Option<String>,
    pub bit_rate: Option<u64>,
    pub bit_depth: Option<u64>,
    pub pixel_format: Option<String>,
    pub profile: Option<String>,
    pub level: Option<i64>,
    pub ref_frames: Option<u64>,
    pub width: Option<u64>,
    pub height: Option<u64>,
    pub fps: Option<f64>,
    pub aspect_ratio: Option<String>,
    pub color_primaries: Option<String>,
    pub color_range: Option<String>,
    pub color_space: Option<String>,
    pub color_transfer: Option<String>,
    pub dv_profile: Option<u64>,
    pub channels: Option<u64>,
    pub sample_rate: Option<u64>,
    pub channel_layout: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MediaProbeVersion {
    pub container: Option<String>,
    pub duration: Option<f64>,
    pub size: Option<u64>,
    pub bitrate: Option<u64>,
    pub chapters: Option<Vec<Value>>,
    #[serde(default)]
    pub sources: Vec<ProbeSource>,
    #[serde(default)]
    pub tracks: Vec<TrackDetail>,
}

fn env_opt(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().trim_matches('"').trim_matches('\'').to_string())
        .filter(|s| !s.is_empty())
}

pub fn remuxdb_enabled() -> bool {
    match env_opt("REMUXDB_ENABLED") {
        Some(v) => !matches!(v.to_ascii_lowercase().as_str(), "false" | "0" | "no"),
        None => true,
    }
}

pub fn remuxdb_base_url() -> String {
    env_opt("REMUXDB_BASE_URL")
        .map(|u| u.trim_end_matches('/').to_string())
        .unwrap_or_else(|| DEFAULT_REMUXDB_URL.to_string())
}

pub fn remuxdb_cache_ttl() -> u64 {
    env_opt("REMUXDB_CACHE_TTL")
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(6 * 3600)
}

pub async fn fetch_probe_versions(
    http: &reqwest::Client,
    imdb_id: &str,
    season: Option<u32>,
    episode: Option<u32>,
) -> Vec<MediaProbeVersion> {
    if !remuxdb_enabled() || imdb_id.is_empty() {
        return Vec::new();
    }
    let key = format!(
        "{imdb_id}:{}:{}",
        season.map(|s| s.to_string()).unwrap_or_default(),
        episode.map(|e| e.to_string()).unwrap_or_default()
    );
    if let Some(cached) = VERSION_CACHE.get(&key) {
        return cached;
    }

    let id = match (season, episode) {
        (Some(s), Some(e)) => format!("{imdb_id}:{s}:{e}"),
        _ => imdb_id.to_string(),
    };
    let url = format!("{}/api/media/{}/versions", remuxdb_base_url(), encode(&id));
    let Ok(resp) = http
        .get(&url)
        .timeout(Duration::from_secs(2))
        .send()
        .await
    else {
        VERSION_CACHE.set(key, Vec::new(), 60);
        return Vec::new();
    };
    if resp.status().as_u16() == 404 {
        VERSION_CACHE.set(key, Vec::new(), 30 * 60);
        return Vec::new();
    }
    if !resp.status().is_success() {
        VERSION_CACHE.set(key, Vec::new(), 60);
        return Vec::new();
    }
    let versions = resp
        .json::<Vec<MediaProbeVersion>>()
        .await
        .unwrap_or_default();
    let ttl = if versions.is_empty() {
        30 * 60
    } else {
        remuxdb_cache_ttl()
    };
    VERSION_CACHE.set(key, versions.clone(), ttl);
    versions
}

fn base_name(path: Option<&str>) -> Option<String> {
    path.and_then(|p| p.rsplit('/').next())
        .map(|s| s.to_ascii_lowercase())
        .filter(|s| !s.is_empty())
}

pub fn version_to_record(v: &MediaProbeVersion) -> Value {
    let mut tracks = Vec::with_capacity(v.tracks.len());
    for t in &v.tracks {
        let kind = match t.kind.to_ascii_lowercase().as_str() {
            "video" => "video",
            "audio" => "audio",
            "subtitle" | "subtitles" => "subtitle",
            _ => continue,
        };
        let mut obj = serde_json::Map::new();
        obj.insert("index".to_string(), json!(t.idx.max(0)));
        obj.insert("type".to_string(), json!(kind));
        if let Some(ref c) = t.codec {
            obj.insert("codec".to_string(), json!(c));
        }
        if let Some(ref p) = t.profile {
            obj.insert("profile".to_string(), json!(p));
        }
        if let Some(ref l) = t.language {
            obj.insert("language".to_string(), json!(l));
        }
        if let Some(ref tt) = t.title {
            obj.insert("title".to_string(), json!(tt));
        }
        if let Some(br) = t.bit_rate {
            obj.insert("bitrate".to_string(), json!(br));
        }
        if t.is_default {
            obj.insert("default".to_string(), json!(true));
        }
        if t.is_forced {
            obj.insert("forced".to_string(), json!(true));
        }
        if t.is_hearing_impaired {
            obj.insert("hearingImpaired".to_string(), json!(true));
        }
        if kind == "video" {
            if let Some(w) = t.width {
                obj.insert("width".to_string(), json!(w));
            }
            if let Some(h) = t.height {
                obj.insert("height".to_string(), json!(h));
            }
            if let Some(fps) = t.fps {
                obj.insert("fps".to_string(), json!(fps));
            }
            if let Some(bd) = t.bit_depth {
                obj.insert("bitDepth".to_string(), json!(bd));
            }
            if let Some(ref pf) = t.pixel_format {
                obj.insert("pixelFormat".to_string(), json!(pf));
            }
            if let Some(ref cp) = t.color_primaries {
                obj.insert("colorPrimaries".to_string(), json!(cp));
            }
            if let Some(ref cr) = t.color_range {
                obj.insert("colorRange".to_string(), json!(cr));
            }
            if let Some(ref cs) = t.color_space {
                obj.insert("colorSpace".to_string(), json!(cs));
            }
            if let Some(ref ct) = t.color_transfer {
                obj.insert("colorTransfer".to_string(), json!(ct));
            }
            if let Some(ref ar) = t.aspect_ratio {
                obj.insert("aspectRatio".to_string(), json!(ar));
            }
            if let Some(lvl) = t.level {
                obj.insert("level".to_string(), json!(lvl));
            }
            if let Some(rf) = t.ref_frames {
                obj.insert("refFrames".to_string(), json!(rf));
            }
            if let Some(dvp) = t.dv_profile {
                obj.insert("dvProfile".to_string(), json!(dvp));
            }
            if t.hdr10_plus_present {
                obj.insert("hdr10Plus".to_string(), json!(true));
            }
        } else if kind == "audio" {
            if let Some(ch) = t.channels {
                obj.insert("channels".to_string(), json!(ch));
            }
            if let Some(ref cl) = t.channel_layout {
                obj.insert("channelLayout".to_string(), json!(cl));
            }
            if let Some(sr) = t.sample_rate {
                obj.insert("sampleRate".to_string(), json!(sr));
            }
        }
        tracks.push(Value::Object(obj));
    }
    json!({
        "container": v.container,
        "duration": v.duration,
        "size": v.size,
        "bitrate": v.bitrate,
        "chapters": v.chapters.as_ref().is_some_and(|c| !c.is_empty()),
        "tracks": tracks,
        "reportedBy": "remuxdb",
    })
}

pub fn match_entry<'a>(
    versions: &'a [MediaProbeVersion],
    stream: &ParsedStream,
) -> Option<&'a MediaProbeVersion> {
    let hash = stream
        .torrent
        .as_ref()
        .and_then(|t| t.info_hash.as_deref())
        .map(|s| s.to_ascii_lowercase());
    if let Some(ref h) = hash {
        let name = base_name(stream.filename.as_deref());
        let file_idx = stream.torrent.as_ref().and_then(|t| t.file_idx).map(|n| n as i64);
        let size = stream.size;
        let candidates: Vec<&MediaProbeVersion> = versions
            .iter()
            .filter(|v| {
                v.sources.iter().any(|s| {
                    s.torrent_info_hash
                        .as_deref()
                        .is_some_and(|sh| sh.eq_ignore_ascii_case(h))
                })
            })
            .collect();
        if let Some(ref target_name) = name {
            if let Some(m) = candidates.iter().find(|v| {
                v.sources.iter().any(|s| {
                    s.torrent_info_hash
                        .as_deref()
                        .is_some_and(|sh| sh.eq_ignore_ascii_case(h))
                        && base_name(s.filename.as_deref()).as_deref() == Some(target_name)
                })
            }) {
                return Some(m);
            }
        }
        if let Some(fi) = file_idx {
            if let Some(m) = candidates.iter().find(|v| {
                v.sources.iter().any(|s| {
                    s.torrent_info_hash
                        .as_deref()
                        .is_some_and(|sh| sh.eq_ignore_ascii_case(h))
                        && s.torrent_file_idx == Some(fi)
                })
            }) {
                return Some(m);
            }
        }
        if file_idx.is_none() {
            if let Some(sz) = size.filter(|n| *n > 0) {
                if let Some(m) = candidates.iter().find(|v| {
                    v.size
                        .is_some_and(|vs| vs.abs_diff(sz) <= (sz / 100).max(1))
                }) {
                    return Some(m);
                }
            }
        }
    }
    None
}

pub async fn enrich_streams(
    http: &reqwest::Client,
    ctx: &StreamContext,
    streams: &mut [ParsedStream],
) {
    if !remuxdb_enabled() || streams.is_empty() {
        return;
    }
    let imdb_id = ctx
        .parsed_id
        .as_ref()
        .filter(|p| p.id_type == crate::crypto::IdType::ImdbId)
        .map(|p| p.value.as_str());
    let Some(imdb) = imdb_id else {
        return;
    };
    let season = ctx
        .parsed_id
        .as_ref()
        .and_then(|p| p.season.as_deref())
        .and_then(|s| s.parse::<u32>().ok());
    let episode = ctx
        .parsed_id
        .as_ref()
        .and_then(|p| p.episode.as_deref())
        .and_then(|s| s.parse::<u32>().ok());

    let versions = fetch_probe_versions(http, imdb, season, episode).await;
    if versions.is_empty() {
        return;
    }
    let should_backfill = configured_backfill_sources().iter().any(|s| s == "remuxdb");
    for s in streams.iter_mut() {
        let already_higher = s
            .parsed_file
            .as_ref()
            .and_then(|pf| pf.media_info_source.as_deref())
            .is_some_and(|src| matches!(src, "local" | "stremthru"));
        if already_higher {
            continue;
        }
        if let Some(matched) = match_entry(&versions, s) {
            let rec = version_to_record(matched);
            apply_record_to_stream(s, &rec, "remuxdb");
            if should_backfill {
                if let Some(hash) = s
                    .torrent
                    .as_ref()
                    .and_then(|t| t.info_hash.as_deref())
                    .filter(|h| !h.is_empty())
                {
                    let fname = s.filename.as_deref().unwrap_or("video.mkv");
                    MEDIA_INFO_PROBER.record_backfill_file(
                        &format!("btih:{}", hash.to_ascii_lowercase()),
                        fname,
                        "remuxdb",
                        matched.size,
                        rec,
                    );
                }
            }
        }
    }
}
