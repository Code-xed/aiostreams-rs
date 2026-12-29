use chrono::Utc;
use dashmap::DashMap;
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio::sync::{broadcast, Notify, Semaphore};
use uuid::Uuid;

use crate::db::Database;
use crate::error::{ApiError, ErrorCode};
use crate::models::{MediaTrack as StreamMediaTrack, ParsedFile, ParsedStream};

pub const MEDIA_INFO_PROBE_PATHS: &[&str] = &["stremio", "jellyfin", "library", "shares"];
pub const PROBE_OUTCOMES: &[&str] = &[
    "stored",
    "sent",
    "applied",
    "empty",
    "failed",
    "timeout",
    "cancelled",
];
const DEBOUNCE_WINDOW: Duration = Duration::from_secs(5 * 60);
const FRAME_SAMPLE: &str = "%+#5";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeJob {
    pub id: String,
    pub release_key: String,
    pub file: String,
    pub path: String,
    pub kind: String,
    pub reader: String,
    pub stage: String,
    pub queued_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    pub bytes_read: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProberSnapshot {
    pub enabled: bool,
    pub jobs: Vec<ProbeJob>,
    pub limits: ProbeLimits,
    pub ffprobe: FfprobeStatus,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeLimits {
    pub concurrency: usize,
    pub queue: usize,
    pub timeout_seconds: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FfprobeStatus {
    pub path: String,
    pub missing: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeRequest {
    pub url: String,
    pub release_key: Option<String>,
    pub file: Option<String>,
    pub path: Option<String>,
    pub kind: Option<String>,
    pub reader: Option<String>,
    pub origin: Option<String>,
    pub title: Option<String>,
    pub size: Option<i64>,
}

#[derive(Debug, Clone)]
struct CachedMediaEntry {
    file: String,
    origin: String,
    info: Value,
}

struct LiveJobEntry {
    job: ProbeJob,
    cancelled: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
}

#[derive(Debug, Clone, Default)]
struct LookupHour {
    hour: i64,
    eligible: u64,
    filled: HashMap<String, u64>,
}

pub struct MediaInfoProber {
    jobs: DashMap<String, LiveJobEntry>,
    cache: DashMap<String, Vec<CachedMediaEntry>>,
    recent: DashMap<String, Instant>,
    lookups: Mutex<VecDeque<LookupHour>>,
    semaphore: OnceLock<Arc<Semaphore>>,
    db: OnceLock<Database>,
    events: broadcast::Sender<Option<String>>,
    ffprobe_missing: AtomicBool,
}

pub static MEDIA_INFO_PROBER: Lazy<MediaInfoProber> = Lazy::new(|| {
    let (tx, _rx) = broadcast::channel(128);
    MediaInfoProber {
        jobs: DashMap::new(),
        cache: DashMap::new(),
        recent: DashMap::new(),
        lookups: Mutex::new(VecDeque::with_capacity(26)),
        semaphore: OnceLock::new(),
        db: OnceLock::new(),
        events: tx,
        ffprobe_missing: AtomicBool::new(false),
    }
});

fn env_trimmed(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().trim_matches('"').trim_matches('\'').to_string())
        .filter(|s| !s.is_empty())
}

pub fn configured_ffprobe_path() -> String {
    env_trimmed("FFPROBE_PATH").unwrap_or_else(|| "ffprobe".to_string())
}

pub fn configured_probe_enabled() -> bool {
    match env_trimmed("MEDIA_INFO_PROBE") {
        Some(v) => !matches!(v.to_ascii_lowercase().as_str(), "false" | "0" | "no"),
        None => true,
    }
}

pub fn configured_store_probes() -> bool {
    match env_trimmed("MEDIA_INFO_STORE_PROBES") {
        Some(v) => !matches!(v.to_ascii_lowercase().as_str(), "false" | "0" | "no"),
        None => true,
    }
}

pub fn configured_probe_on() -> Vec<String> {
    match env_trimmed("MEDIA_INFO_PROBE_ON") {
        Some(raw) => raw
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| MEDIA_INFO_PROBE_PATHS.contains(&s.as_str()))
            .collect(),
        None => vec![
            "stremio".to_string(),
            "jellyfin".to_string(),
            "library".to_string(),
        ],
    }
}

pub fn configured_backfill_sources() -> Vec<String> {
    match env_trimmed("MEDIA_INFO_BACKFILL") {
        Some(raw) => raw
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| matches!(s.as_str(), "stremthru" | "remuxdb"))
            .collect(),
        None => vec!["stremthru".to_string()],
    }
}

pub fn configured_probe_timeout_secs() -> u64 {
    env_trimmed("MEDIA_INFO_PROBE_TIMEOUT")
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(90)
}

pub fn configured_max_concurrent_probes() -> usize {
    env_trimmed("MEDIA_INFO_MAX_CONCURRENT_PROBES")
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(1)
}

pub fn configured_max_queued_probes() -> usize {
    env_trimmed("MEDIA_INFO_MAX_QUEUED_PROBES")
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(50)
}

pub async fn ffprobe_version(path: &str) -> Option<String> {
    let fut = Command::new(path).arg("-version").output();
    let out = match tokio::time::timeout(Duration::from_secs(3), fut).await {
        Ok(Ok(o)) if o.status.success() => o,
        _ => {
            MEDIA_INFO_PROBER
                .ffprobe_missing
                .store(true, Ordering::Relaxed);
            return None;
        }
    };
    MEDIA_INFO_PROBER
        .ffprobe_missing
        .store(false, Ordering::Relaxed);
    let text = String::from_utf8_lossy(&out.stdout);
    text.lines()
        .next()
        .map(|l| l.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn clean_text(v: Option<&Value>, max_len: usize) -> Option<String> {
    v.and_then(|x| x.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(max_len).collect())
}

fn nonneg_f64(v: Option<&Value>) -> Option<f64> {
    let val = match v? {
        Value::Number(n) => n.as_f64(),
        Value::String(s) if !s.trim().is_empty() => s.trim().parse::<f64>().ok(),
        _ => None,
    }?;
    (val.is_finite() && val >= 0.0).then_some(val)
}

fn nonneg_u64(v: Option<&Value>) -> Option<u64> {
    nonneg_f64(v).map(|n| n.round() as u64)
}

fn parse_frame_rate(raw: Option<&str>) -> Option<f64> {
    let s = raw?.trim();
    if s.is_empty() {
        return None;
    }
    let fps = if let Some((num_s, den_s)) = s.split_once('/') {
        let num = num_s.parse::<f64>().ok()?;
        let den = den_s.parse::<f64>().ok()?;
        if den == 0.0 {
            return None;
        }
        num / den
    } else {
        s.parse::<f64>().ok()?
    };
    (fps.is_finite() && fps > 0.0).then_some((fps * 1000.0).round() / 1000.0)
}

fn pixel_bit_depth(pix_fmt: Option<&str>) -> Option<u64> {
    let pf = pix_fmt?;
    if let Some(pos) = pf.find('p') {
        let tail = &pf[pos + 1..];
        let digits: String = tail.chars().take_while(|c| c.is_ascii_digit()).collect();
        if digits.len() >= 2 {
            if let Ok(d) = digits[..2].parse::<u64>() {
                return Some(d);
            }
        }
    }
    if pf.starts_with("yuv") && pf.ends_with('p') {
        return Some(8);
    }
    None
}

fn clean_codec_tag(raw: Option<&str>) -> Option<String> {
    let s = raw?.trim();
    if s.is_empty() || s.chars().all(|c| matches!(c, '[' | '0' | ']')) {
        return None;
    }
    Some(s.chars().take(64).collect())
}

pub fn ffprobe_json_to_record(output: &Value) -> Option<Value> {
    let streams = output.get("streams").and_then(|v| v.as_array())?;
    let mut hdr10_plus_idx: HashSet<i64> = HashSet::new();
    if let Some(frames) = output.get("frames").and_then(|v| v.as_array()) {
        for frame in frames {
            let Some(si) = frame.get("stream_index").and_then(|v| v.as_i64()) else {
                continue;
            };
            let has_hdr10_plus = frame
                .get("side_data_list")
                .and_then(|v| v.as_array())
                .is_some_and(|sd| {
                    sd.iter().any(|item| {
                        matches!(
                            item.get("side_data_type").and_then(|v| v.as_str()),
                            Some(
                                "HDR Dynamic Metadata SMPTE2094-40 (HDR10+)"
                                    | "HDR10+ Dynamic Metadata (SMPTE 2094-40)"
                            )
                        )
                    })
                });
            if has_hdr10_plus {
                hdr10_plus_idx.insert(si);
            }
        }
    }

    let mut tracks = Vec::new();
    for s in streams {
        let index = s.get("index").and_then(|v| v.as_i64()).unwrap_or(0);
        let codec_type = s.get("codec_type").and_then(|v| v.as_str()).unwrap_or("");
        let disp = s.get("disposition");
        let flag = |key: &str| -> Option<bool> {
            (disp.and_then(|d| d.get(key)).and_then(|v| v.as_i64()) == Some(1)).then_some(true)
        };
        let tags = s.get("tags");
        let codec = clean_text(s.get("codec_name"), 128);
        let profile = clean_text(s.get("profile"), 128);
        let language = clean_text(tags.and_then(|t| t.get("language")), 64);
        let title = clean_text(tags.and_then(|t| t.get("title")), 512);
        let bitrate = nonneg_u64(s.get("bit_rate").or_else(|| tags.and_then(|t| t.get("BPS"))));

        let mut obj = serde_json::Map::new();
        obj.insert("index".to_string(), json!(index));
        if let Some(v) = codec {
            obj.insert("codec".to_string(), json!(v));
        }
        if let Some(v) = profile {
            obj.insert("profile".to_string(), json!(v));
        }
        if let Some(v) = language {
            obj.insert("language".to_string(), json!(v));
        }
        if let Some(v) = title {
            obj.insert("title".to_string(), json!(v));
        }
        if let Some(v) = bitrate {
            obj.insert("bitrate".to_string(), json!(v));
        }
        for (dst, src) in [
            ("default", "default"),
            ("forced", "forced"),
            ("hearingImpaired", "hearing_impaired"),
            ("visualImpaired", "visual_impaired"),
            ("commentary", "comment"),
            ("dub", "dub"),
            ("original", "original"),
        ] {
            if flag(src) == Some(true) {
                obj.insert(dst.to_string(), json!(true));
            }
        }

        match codec_type {
            "video" => {
                if flag("attached_pic") == Some(true) {
                    continue;
                }
                obj.insert("type".to_string(), json!("video"));
                if let Some(w) = nonneg_u64(s.get("width")) {
                    obj.insert("width".to_string(), json!(w));
                }
                if let Some(h) = nonneg_u64(s.get("height")) {
                    obj.insert("height".to_string(), json!(h));
                }
                if let Some(fps) = parse_frame_rate(s.get("r_frame_rate").and_then(|v| v.as_str()))
                {
                    obj.insert("fps".to_string(), json!(fps));
                }
                if let Some(afps) =
                    parse_frame_rate(s.get("avg_frame_rate").and_then(|v| v.as_str()))
                {
                    obj.insert("avgFps".to_string(), json!(afps));
                }
                let pix_fmt = clean_text(s.get("pix_fmt"), 64);
                let bit_depth = nonneg_u64(s.get("bits_per_raw_sample"))
                    .or_else(|| pixel_bit_depth(pix_fmt.as_deref()));
                if let Some(bd) = bit_depth {
                    obj.insert("bitDepth".to_string(), json!(bd));
                }
                if let Some(pf) = pix_fmt {
                    obj.insert("pixelFormat".to_string(), json!(pf));
                }
                for (dst, src) in [
                    ("colorPrimaries", "color_primaries"),
                    ("colorRange", "color_range"),
                    ("colorSpace", "color_space"),
                    ("colorTransfer", "color_transfer"),
                    ("aspectRatio", "display_aspect_ratio"),
                ] {
                    if let Some(v) = clean_text(s.get(src), 64) {
                        obj.insert(dst.to_string(), json!(v));
                    }
                }
                if let Some(ct) = clean_codec_tag(s.get("codec_tag_string").and_then(|v| v.as_str()))
                {
                    obj.insert("codecTag".to_string(), json!(ct));
                }
                if let Some(lvl) = s.get("level").and_then(|v| v.as_i64()) {
                    obj.insert("level".to_string(), json!(lvl));
                }
                if let Some(refs) = nonneg_u64(s.get("refs")) {
                    obj.insert("refFrames".to_string(), json!(refs));
                }
                if let Some(fo) = s.get("field_order").and_then(|v| v.as_str()) {
                    if fo != "unknown" {
                        obj.insert("interlaced".to_string(), json!(fo != "progressive"));
                    }
                }
                if let Some(dovi) = s
                    .get("side_data_list")
                    .and_then(|v| v.as_array())
                    .and_then(|arr| {
                        arr.iter().find(|sd| {
                            sd.get("side_data_type").and_then(|v| v.as_str())
                                == Some("DOVI configuration record")
                        })
                    })
                {
                    if let Some(p) = nonneg_u64(dovi.get("dv_profile")) {
                        obj.insert("dvProfile".to_string(), json!(p));
                    }
                    if let Some(l) = nonneg_u64(dovi.get("dv_level")) {
                        obj.insert("dvLevel".to_string(), json!(l));
                    }
                    if let Some(cid) = nonneg_u64(dovi.get("dv_bl_signal_compatibility_id")) {
                        obj.insert("dvCompatibilityId".to_string(), json!(cid));
                    }
                }
                if hdr10_plus_idx.contains(&index) {
                    obj.insert("hdr10Plus".to_string(), json!(true));
                }
                tracks.push(Value::Object(obj));
            }
            "audio" => {
                obj.insert("type".to_string(), json!("audio"));
                if let Some(ch) = nonneg_u64(s.get("channels")) {
                    obj.insert("channels".to_string(), json!(ch));
                }
                if let Some(cl) = clean_text(s.get("channel_layout"), 64) {
                    obj.insert("channelLayout".to_string(), json!(cl));
                }
                if let Some(sr) = nonneg_u64(s.get("sample_rate")) {
                    obj.insert("sampleRate".to_string(), json!(sr));
                }
                tracks.push(Value::Object(obj));
            }
            "subtitle" => {
                obj.insert("type".to_string(), json!("subtitle"));
                tracks.push(Value::Object(obj));
            }
            _ => {}
        }
    }

    if tracks.is_empty() {
        return None;
    }
    tracks.sort_unstable_by_key(|t| t.get("index").and_then(|v| v.as_i64()).unwrap_or(0));

    let format = output.get("format");
    let chapters = output
        .get("chapters")
        .and_then(|c| c.as_array())
        .is_some_and(|a| !a.is_empty());

    let mut record = serde_json::Map::new();
    if let Some(c) = clean_text(format.and_then(|f| f.get("format_name")), 128) {
        record.insert("container".to_string(), json!(c));
    }
    if let Some(d) = nonneg_f64(format.and_then(|f| f.get("duration"))) {
        record.insert("duration".to_string(), json!(d));
    }
    if let Some(sz) = nonneg_u64(format.and_then(|f| f.get("size"))) {
        record.insert("size".to_string(), json!(sz));
    }
    if let Some(br) = nonneg_u64(format.and_then(|f| f.get("bit_rate"))) {
        record.insert("bitrate".to_string(), json!(br));
    }
    record.insert("chapters".to_string(), json!(chapters));
    record.insert("tracks".to_string(), Value::Array(tracks));
    record.insert("reportedBy".to_string(), json!("ffprobe"));
    Some(Value::Object(record))
}

pub fn from_wire_media_info(wire: &Value) -> Option<Value> {
    let mut tracks = Vec::new();
    if let Some(video) = wire.get("video").and_then(|v| v.as_object()) {
        let mut obj = serde_json::Map::new();
        obj.insert("index".to_string(), json!(tracks.len()));
        obj.insert("type".to_string(), json!("video"));
        if let Some(c) = clean_text(video.get("codec"), 64) {
            obj.insert("codec".to_string(), json!(c));
        }
        if let Some(w) = nonneg_u64(video.get("w")) {
            obj.insert("width".to_string(), json!(w));
        }
        if let Some(h) = nonneg_u64(video.get("h")) {
            obj.insert("height".to_string(), json!(h));
        }
        if let Some(hdr) = video.get("hdr").and_then(|v| v.as_array()) {
            let tags: Vec<Value> = hdr
                .iter()
                .filter_map(|t| clean_text(Some(t), 16).map(|s| json!(s)))
                .collect();
            if !tags.is_empty() {
                obj.insert("hdr".to_string(), Value::Array(tags));
            }
        }
        tracks.push(Value::Object(obj));
    }
    if let Some(audios) = wire.get("audio").and_then(|v| v.as_array()) {
        for a in audios {
            let mut obj = serde_json::Map::new();
            obj.insert("index".to_string(), json!(tracks.len()));
            obj.insert("type".to_string(), json!("audio"));
            for (dst, src) in [
                ("codec", "codec"),
                ("profile", "profile"),
                ("language", "lang"),
                ("title", "title"),
                ("channelLayout", "ch_layout"),
            ] {
                if let Some(s) = clean_text(a.get(src), 128) {
                    obj.insert(dst.to_string(), json!(s));
                }
            }
            if let Some(ch) = nonneg_u64(a.get("ch")) {
                obj.insert("channels".to_string(), json!(ch));
            }
            if let Some(sr) = nonneg_u64(a.get("sample_rate")) {
                obj.insert("sampleRate".to_string(), json!(sr));
            }
            if let Some(br) = nonneg_u64(a.get("br")) {
                obj.insert("bitrate".to_string(), json!(br));
            }
            for (dst, src) in [
                ("default", "default"),
                ("hearingImpaired", "hearing_impaired"),
                ("visualImpaired", "visual_impaired"),
                ("commentary", "commentary"),
                ("dub", "dub"),
                ("original", "original"),
            ] {
                if a.get(src).and_then(|v| v.as_bool()) == Some(true) {
                    obj.insert(dst.to_string(), json!(true));
                }
            }
            tracks.push(Value::Object(obj));
        }
    }
    if let Some(subs) = wire.get("subtitle").and_then(|v| v.as_array()) {
        for sub in subs {
            let mut obj = serde_json::Map::new();
            obj.insert("index".to_string(), json!(tracks.len()));
            obj.insert("type".to_string(), json!("subtitle"));
            for (dst, src) in [("codec", "codec"), ("language", "lang"), ("title", "title")] {
                if let Some(s) = clean_text(sub.get(src), 128) {
                    obj.insert(dst.to_string(), json!(s));
                }
            }
            for (dst, src) in [
                ("default", "default"),
                ("forced", "forced"),
                ("hearingImpaired", "hearing_impaired"),
            ] {
                if sub.get(src).and_then(|v| v.as_bool()) == Some(true) {
                    obj.insert(dst.to_string(), json!(true));
                }
            }
            tracks.push(Value::Object(obj));
        }
    }
    if tracks.is_empty() {
        return None;
    }
    let fmt = wire.get("format");
    let mut rec = serde_json::Map::new();
    if let Some(c) = clean_text(fmt.and_then(|f| f.get("n")), 64) {
        rec.insert("container".to_string(), json!(c));
    }
    if let Some(dur_ns) = nonneg_f64(fmt.and_then(|f| f.get("dur"))) {
        if dur_ns > 0.0 {
            rec.insert("duration".to_string(), json!(dur_ns / 1_000_000_000.0));
        }
    }
    if let Some(sz) = nonneg_u64(fmt.and_then(|f| f.get("s"))) {
        rec.insert("size".to_string(), json!(sz));
    }
    if let Some(br) = nonneg_u64(fmt.and_then(|f| f.get("br"))) {
        rec.insert("bitrate".to_string(), json!(br));
    }
    rec.insert(
        "chapters".to_string(),
        json!(wire.get("has_chapters").and_then(|v| v.as_bool()).unwrap_or(false)),
    );
    rec.insert("tracks".to_string(), Value::Array(tracks));
    let src = clean_text(wire.get("src"), 32).unwrap_or_else(|| "stremthru".to_string());
    rec.insert("reportedBy".to_string(), json!(src));
    Some(Value::Object(rec))
}

fn origin_rank(origin: &str) -> u8 {
    if origin == "local" {
        0
    } else if origin == "remuxdb" {
        2
    } else {
        1
    }
}

fn map_video_codec(codec: &str) -> Option<&'static str> {
    match codec.to_ascii_lowercase().as_str() {
        "hevc" | "h265" => Some("HEVC"),
        "h264" | "avc" => Some("AVC"),
        "av1" => Some("AV1"),
        "vp9" => Some("VP9"),
        "vc1" => Some("VC-1"),
        "mpeg2video" => Some("MPEG-2"),
        _ => None,
    }
}

fn map_audio_codec(codec: &str, profile: Option<&str>, title: Option<&str>) -> Vec<&'static str> {
    let mut tags = Vec::new();
    let lower_c = codec.to_ascii_lowercase();
    let lower_p = profile.unwrap_or("").to_ascii_lowercase();
    let lower_t = title.unwrap_or("").to_ascii_lowercase();
    match lower_c.as_str() {
        "truehd" => tags.push("TrueHD"),
        "eac3" => tags.push("EAC3"),
        "ac3" => tags.push("AC3"),
        "aac" => tags.push("AAC"),
        "flac" => tags.push("FLAC"),
        "opus" => tags.push("Opus"),
        "dts" => {
            if lower_p.contains("ma") {
                tags.push("DTS-HD MA");
            } else if lower_p.contains("hra") || lower_p.contains("hd") {
                tags.push("DTS-HD");
            } else if lower_p.contains("x") {
                tags.push("DTS:X");
            } else {
                tags.push("DTS");
            }
        }
        _ => {}
    }
    if lower_p.contains("atmos") || lower_t.contains("atmos") {
        tags.push("Atmos");
    }
    if lower_p.contains("dts:x") || lower_t.contains("dts:x") {
        tags.push("DTS:X");
    }
    tags
}

fn map_channels(ch: u64, layout: Option<&str>) -> Option<String> {
    if let Some(l) = layout {
        let low = l.to_ascii_lowercase();
        if low.contains("7.1") {
            return Some("7.1".to_string());
        }
        if low.contains("5.1") {
            return Some("5.1".to_string());
        }
        if low.contains("2.1") {
            return Some("2.1".to_string());
        }
        if low.contains("stereo") || low.contains("2.0") {
            return Some("2.0".to_string());
        }
        if low.contains("mono") {
            return Some("1.0".to_string());
        }
    }
    match ch {
        8 => Some("7.1".to_string()),
        6 => Some("5.1".to_string()),
        3 => Some("2.1".to_string()),
        2 => Some("2.0".to_string()),
        1 => Some("1.0".to_string()),
        n if n > 0 => Some(format!("{n}.0")),
        _ => None,
    }
}

fn iso_language_name(code: &str) -> String {
    match code.to_ascii_lowercase().as_str() {
        "eng" | "en" => "English".to_string(),
        "jpn" | "ja" => "Japanese".to_string(),
        "spa" | "es" => "Spanish".to_string(),
        "fre" | "fra" | "fr" => "French".to_string(),
        "ger" | "deu" | "de" => "German".to_string(),
        "ita" | "it" => "Italian".to_string(),
        "por" | "pt" => "Portuguese".to_string(),
        "rus" | "ru" => "Russian".to_string(),
        "kor" | "ko" => "Korean".to_string(),
        "chi" | "zho" | "zh" => "Chinese".to_string(),
        "hin" | "hi" => "Hindi".to_string(),
        "ara" | "ar" => "Arabic".to_string(),
        "dut" | "nld" | "nl" => "Dutch".to_string(),
        "pol" | "pl" => "Polish".to_string(),
        "tur" | "tr" => "Turkish".to_string(),
        "swe" | "sv" => "Swedish".to_string(),
        "nor" | "no" | "nob" | "nno" => "Norwegian".to_string(),
        "dan" | "da" => "Danish".to_string(),
        "fin" | "fi" => "Finnish".to_string(),
        "und" => String::new(),
        other => other.to_string(),
    }
}

fn push_unique(vec: &mut Vec<String>, item: String) {
    if !item.is_empty() && !vec.iter().any(|existing| existing.eq_ignore_ascii_case(&item)) {
        vec.push(item);
    }
}

pub fn apply_record_to_stream(stream: &mut ParsedStream, record: &Value, origin: &str) {
    let pf = stream.parsed_file.get_or_insert_with(ParsedFile::default);
    pf.media_info_source = Some(origin.to_string());

    if let Some(dur) = record.get("duration").and_then(|v| v.as_f64()) {
        if dur > 0.0 && stream.duration.is_none() {
            stream.duration = Some((dur * 1000.0).round() as u64);
        }
    }
    if let Some(br) = record.get("bitrate").and_then(|v| v.as_u64()) {
        if br > 0 && stream.bitrate.is_none() {
            stream.bitrate = Some(br);
        }
    }

    let Some(tracks) = record.get("tracks").and_then(|v| v.as_array()) else {
        return;
    };

    let mut audio_tracks = Vec::new();
    let mut subtitle_tracks = Vec::new();
    let mut audio_langs = Vec::new();
    let mut sub_langs = Vec::new();
    let mut audio_tags = Vec::new();
    let mut channels_list = Vec::new();

    for t in tracks {
        let kind = t.get("type").and_then(|v| v.as_str()).unwrap_or("");
        match kind {
            "video" => {
                if pf.resolution.is_none() {
                    let w = t.get("width").and_then(|v| v.as_u64()).unwrap_or(0);
                    let h = t.get("height").and_then(|v| v.as_u64()).unwrap_or(0);
                    if w >= 3200 || h >= 1800 {
                        pf.resolution = Some("2160p".to_string());
                    } else if w >= 1800 || h >= 1000 {
                        pf.resolution = Some("1080p".to_string());
                    } else if w >= 1200 || h >= 700 {
                        pf.resolution = Some("720p".to_string());
                    } else if h > 0 {
                        pf.resolution = Some(format!("{h}p"));
                    }
                }
                if pf.encode.is_none() {
                    if let Some(c) = t.get("codec").and_then(|v| v.as_str()).and_then(map_video_codec) {
                        pf.encode = Some(c.to_string());
                    }
                }
                if let Some(hdr_arr) = t.get("hdr").and_then(|v| v.as_array()) {
                    for h in hdr_arr.iter().filter_map(|x| x.as_str()) {
                        let norm = match h.to_ascii_lowercase().as_str() {
                            "dv" => "DV",
                            "hdr10+" => "HDR10+",
                            "hdr10" => "HDR10",
                            "hlg" => "HLG",
                            _ => h,
                        };
                        push_unique(&mut pf.visual_tags, norm.to_string());
                    }
                }
                if let Some(dvp) = t.get("dvProfile").and_then(|v| v.as_u64()) {
                    pf.dv_profile = Some(dvp as u32);
                    push_unique(&mut pf.visual_tags, "DV".to_string());
                }
                if t.get("hdr10Plus").and_then(|v| v.as_bool()) == Some(true) {
                    push_unique(&mut pf.visual_tags, "HDR10+".to_string());
                } else if let Some(ct) = t.get("colorTransfer").and_then(|v| v.as_str()) {
                    if ct == "smpte2084" {
                        push_unique(&mut pf.visual_tags, "HDR10".to_string());
                    } else if ct == "arib-std-b67" {
                        push_unique(&mut pf.visual_tags, "HLG".to_string());
                    }
                }
            }
            "audio" => {
                let codec = t.get("codec").and_then(|v| v.as_str());
                let profile = t.get("profile").and_then(|v| v.as_str());
                let title = t.get("title").and_then(|v| v.as_str());
                let lang_raw = t.get("language").and_then(|v| v.as_str());
                let lang_name = lang_raw.map(iso_language_name).filter(|s| !s.is_empty());
                if let Some(ref ln) = lang_name {
                    push_unique(&mut audio_langs, ln.clone());
                }
                let mut tags_for_track = Vec::new();
                if let Some(c) = codec {
                    for tag in map_audio_codec(c, profile, title) {
                        push_unique(&mut audio_tags, tag.to_string());
                        tags_for_track.push(tag.to_string());
                    }
                }
                let ch_str = t
                    .get("channels")
                    .and_then(|v| v.as_u64())
                    .and_then(|n| map_channels(n, t.get("channelLayout").and_then(|v| v.as_str())));
                if let Some(ref c) = ch_str {
                    push_unique(&mut channels_list, c.clone());
                }
                audio_tracks.push(StreamMediaTrack {
                    index: t.get("index").and_then(|v| v.as_u64()).map(|n| n as u32),
                    lang: lang_name.or_else(|| lang_raw.map(str::to_string)),
                    codec: codec.map(str::to_string),
                    title: title.map(str::to_string),
                    tag: tags_for_track.first().cloned(),
                    tags: (!tags_for_track.is_empty()).then_some(tags_for_track),
                    channels: ch_str,
                    bitrate: t.get("bitrate").and_then(|v| v.as_u64()),
                    sample_rate: t.get("sampleRate").and_then(|v| v.as_u64()).map(|n| n as u32),
                    default: t.get("default").and_then(|v| v.as_bool()),
                    forced: t.get("forced").and_then(|v| v.as_bool()),
                    commentary: t.get("commentary").and_then(|v| v.as_bool()),
                    dub: t.get("dub").and_then(|v| v.as_bool()),
                    original: t.get("original").and_then(|v| v.as_bool()),
                    hearing_impaired: t.get("hearingImpaired").and_then(|v| v.as_bool()),
                    visual_impaired: t.get("visualImpaired").and_then(|v| v.as_bool()),
                });
            }
            "subtitle" => {
                let lang_raw = t.get("language").and_then(|v| v.as_str());
                let lang_name = lang_raw.map(iso_language_name).filter(|s| !s.is_empty());
                if let Some(ref ln) = lang_name {
                    push_unique(&mut sub_langs, ln.clone());
                }
                subtitle_tracks.push(StreamMediaTrack {
                    index: t.get("index").and_then(|v| v.as_u64()).map(|n| n as u32),
                    lang: lang_name.or_else(|| lang_raw.map(str::to_string)),
                    codec: t.get("codec").and_then(|v| v.as_str()).map(str::to_string),
                    title: t.get("title").and_then(|v| v.as_str()).map(str::to_string),
                    tag: None,
                    tags: None,
                    channels: None,
                    bitrate: t.get("bitrate").and_then(|v| v.as_u64()),
                    sample_rate: None,
                    default: t.get("default").and_then(|v| v.as_bool()),
                    forced: t.get("forced").and_then(|v| v.as_bool()),
                    commentary: None,
                    dub: None,
                    original: None,
                    hearing_impaired: t.get("hearingImpaired").and_then(|v| v.as_bool()),
                    visual_impaired: None,
                });
            }
            _ => {}
        }
    }

    if !audio_tags.is_empty() {
        for tag in audio_tags {
            push_unique(&mut pf.audio_tags, tag);
        }
    }
    if !channels_list.is_empty() {
        for ch in channels_list {
            push_unique(&mut pf.audio_channels, ch);
        }
    }
    if !audio_langs.is_empty() {
        for ln in audio_langs {
            push_unique(&mut pf.languages, ln);
        }
    }
    if !sub_langs.is_empty() {
        let existing = pf.subtitles.get_or_insert_with(Vec::new);
        for ln in sub_langs {
            push_unique(existing, ln);
        }
    }
    if !audio_tracks.is_empty() {
        pf.audio_tracks = Some(audio_tracks);
    }
    if !subtitle_tracks.is_empty() {
        pf.subtitle_tracks = Some(subtitle_tracks);
    }
    if pf.media_info_quality.is_none() {
        pf.media_info_quality = pf.resolution.clone();
    }
}

fn base_filename(path: &str) -> &str {
    path.rsplit(['/', '\\']).next().unwrap_or(path)
}

impl MediaInfoProber {
    pub async fn init_db(&self, db: Database) {
        let _ = self.db.set(db.clone());
        let _ = self
            .semaphore
            .set(Arc::new(Semaphore::new(configured_max_concurrent_probes())));
        match db.media_info_load_cache().await {
            Ok(rows) => {
                for (rk, file, origin, info) in rows {
                    self.insert_cache(&rk, &file, &origin, info);
                }
            }
            Err(e) => {
                tracing::warn!("Failed to preload media_info cache: {e}");
            }
        }
    }

    fn semaphore_ref(&self) -> Arc<Semaphore> {
        self.semaphore
            .get_or_init(|| Arc::new(Semaphore::new(configured_max_concurrent_probes())))
            .clone()
    }

    fn insert_cache(&self, release_key: &str, file: &str, origin: &str, info: Value) {
        let mut list = self.cache.entry(release_key.to_string()).or_default();
        if let Some(existing) = list
            .iter_mut()
            .find(|e| e.file == file && e.origin == origin)
        {
            existing.info = info;
        } else {
            list.push(CachedMediaEntry {
                file: file.to_string(),
                origin: origin.to_string(),
                info,
            });
        }
    }

    fn lookup_cached(&self, release_key: &str, filename: Option<&str>) -> Option<(String, Value)> {
        let entries = self.cache.get(release_key)?;
        if entries.is_empty() {
            return None;
        }
        let target_base = filename.map(base_filename);
        let mut best: Option<&CachedMediaEntry> = None;
        for entry in entries.iter() {
            if let Some(tb) = target_base {
                let eb = base_filename(&entry.file);
                if eb != tb && !entry.file.is_empty() && entries.len() > 1 {
                    continue;
                }
            }
            let replace = match best {
                None => true,
                Some(prev) => origin_rank(&entry.origin) < origin_rank(&prev.origin),
            };
            if replace {
                best = Some(entry);
            }
        }
        best.or_else(|| entries.first())
            .map(|e| (e.origin.clone(), e.info.clone()))
    }

    fn note_lookup(&self, eligible: u64, filled_sources: &[String]) {
        if eligible == 0 && filled_sources.is_empty() {
            return;
        }
        let now_hr = Utc::now().timestamp() / 3600;
        let Ok(mut guard) = self.lookups.lock() else {
            return;
        };
        if guard.back().is_none_or(|b| b.hour != now_hr) {
            guard.push_back(LookupHour {
                hour: now_hr,
                eligible: 0,
                filled: HashMap::new(),
            });
            while guard.front().is_some_and(|f| f.hour <= now_hr - 24) {
                guard.pop_front();
            }
        }
        if let Some(last) = guard.back_mut() {
            last.eligible += eligible;
            for src in filled_sources {
                *last.filled.entry(src.clone()).or_insert(0) += 1;
            }
        }
    }

    pub fn lookup_activity(&self) -> Value {
        let from_hr = Utc::now().timestamp() / 3600 - 23;
        let mut eligible = 0u64;
        let mut by_source: HashMap<String, u64> = HashMap::new();
        if let Ok(guard) = self.lookups.lock() {
            for hr in guard.iter() {
                if hr.hour < from_hr {
                    continue;
                }
                eligible += hr.eligible;
                for (src, n) in &hr.filled {
                    *by_source.entry(src.clone()).or_insert(0) += *n;
                }
            }
        }
        let filled: u64 = by_source.values().sum();
        json!({
            "eligible": eligible,
            "filled": filled,
            "bySource": by_source,
        })
    }

    pub async fn apply_to_streams_with_community(
        &self,
        http: &reqwest::Client,
        streams: &mut [ParsedStream],
    ) {
        let mut eligible = 0u64;
        let mut filled_sources = Vec::new();
        let mut missing_keys = Vec::new();
        for stream in streams.iter_mut() {
            let rk = stream.release_key.clone().or_else(|| {
                stream
                    .torrent
                    .as_ref()
                    .and_then(|t| t.info_hash.as_deref())
                    .filter(|h| !h.is_empty())
                    .map(|h| format!("btih:{}", h.to_ascii_lowercase()))
            });
            let Some(ref key) = rk else {
                continue;
            };
            eligible += 1;
            if let Some((origin, record)) = self.lookup_cached(key, stream.filename.as_deref()) {
                apply_record_to_stream(stream, &record, &origin);
                filled_sources.push(origin);
            } else if !missing_keys.contains(key) {
                missing_keys.push(key.clone());
            }
        }
        if !missing_keys.is_empty() && crate::community::community_media_info_lookups() {
            let remote_rows = crate::community::lookup_keys(http, &missing_keys).await;
            for stream in streams.iter_mut() {
                if stream
                    .parsed_file
                    .as_ref()
                    .and_then(|pf| pf.media_info_source.as_ref())
                    .is_some()
                {
                    continue;
                }
                let rk = stream.release_key.clone().or_else(|| {
                    stream
                        .torrent
                        .as_ref()
                        .and_then(|t| t.info_hash.as_deref())
                        .filter(|h| !h.is_empty())
                        .map(|h| format!("btih:{}", h.to_ascii_lowercase()))
                });
                let Some(ref key) = rk else {
                    continue;
                };
                let target_base = stream.filename.as_deref().map(base_filename);
                if let Some((_, _, rec)) = remote_rows.iter().find(|(k, f, _)| {
                    k == key
                        && target_base
                            .map(|tb| base_filename(f) == tb || f.is_empty())
                            .unwrap_or(true)
                }) {
                    apply_record_to_stream(stream, rec, "remote");
                    filled_sources.push("remote".to_string());
                }
            }
        }
        self.note_lookup(eligible, &filled_sources);
    }

    pub fn record_backfill_file(
        &self,
        release_key: &str,
        file: &str,
        origin: &str,
        size: Option<u64>,
        record: Value,
    ) {
        self.insert_cache(release_key, file, origin, record.clone());
        if let Some(db) = self.db.get().cloned() {
            let rk = release_key.to_string();
            let f = file.to_string();
            let orig = origin.to_string();
            let sz = size.map(|n| n as i64);
            tokio::spawn(async move {
                let _ = db
                    .media_info_upsert_backfill(&rk, &f, &orig, sz, &record)
                    .await;
            });
        }
    }

    pub fn record_stremthru_file(
        &self,
        info_hash: &str,
        file: &str,
        size: Option<u64>,
        wire_media_info: &Value,
    ) {
        if !configured_backfill_sources()
            .iter()
            .any(|s| s == "stremthru")
        {
            return;
        }
        let Some(record) = from_wire_media_info(wire_media_info) else {
            return;
        };
        let release_key = format!("btih:{}", info_hash.to_ascii_lowercase());
        self.record_backfill_file(&release_key, file, "stremthru", size, record);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Option<String>> {
        self.events.subscribe()
    }

    pub fn snapshot(&self, ffprobe_path: &str, enabled: bool) -> ProberSnapshot {
        let mut jobs: Vec<ProbeJob> = self.jobs.iter().map(|e| e.value().job.clone()).collect();
        jobs.sort_unstable_by_key(|j| j.queued_at);
        ProberSnapshot {
            enabled,
            jobs,
            limits: ProbeLimits {
                concurrency: configured_max_concurrent_probes(),
                queue: configured_max_queued_probes(),
                timeout_seconds: configured_probe_timeout_secs(),
            },
            ffprobe: FfprobeStatus {
                path: ffprobe_path.to_string(),
                missing: self.ffprobe_missing.load(Ordering::Relaxed),
            },
        }
    }

    pub fn cancel(&self, id: &str) -> bool {
        let Some(entry) = self.jobs.get(id) else {
            return false;
        };
        entry.cancelled.store(true, Ordering::SeqCst);
        entry.cancel_notify.notify_waiters();
        true
    }

    pub fn queue_background_probe(
        &self,
        req: ProbeRequest,
        request_headers: Option<HashMap<String, String>>,
    ) -> bool {
        if !configured_probe_enabled() || self.ffprobe_missing.load(Ordering::Relaxed) {
            return false;
        }
        let path = req.path.as_deref().unwrap_or("stremio");
        if !configured_probe_on().iter().any(|p| p == path) {
            return false;
        }
        let max_q = configured_max_queued_probes();
        if self.jobs.len() >= max_q {
            return false;
        }
        let rk = req
            .release_key
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| req.url.split('?').next().unwrap_or(&req.url).to_string());
        let file = req
            .file
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "video.mkv".to_string());

        if let Some((origin, _)) = self.lookup_cached(&rk, Some(&file)) {
            if origin == "local" {
                return false;
            }
        }
        let dedupe_key = format!("{rk}:{file}");
        if self
            .jobs
            .iter()
            .any(|j| format!("{}:{}", j.job.release_key, j.job.file) == dedupe_key)
        {
            return false;
        }
        if let Some(prev) = self.recent.get(&dedupe_key) {
            if prev.elapsed() < DEBOUNCE_WINDOW {
                return false;
            }
        }
        self.recent.insert(dedupe_key, Instant::now());
        if self.recent.len() > 4096 {
            self.recent.retain(|_, ts| ts.elapsed() < DEBOUNCE_WINDOW);
        }

        let Some(db) = self.db.get().cloned() else {
            return false;
        };
        tokio::spawn(async move {
            let _ = MEDIA_INFO_PROBER
                .probe_url_with_headers(&db, req, request_headers)
                .await;
        });
        true
    }

    pub async fn probe_url(&self, db: &Database, req: ProbeRequest) -> Result<Value, ApiError> {
        self.probe_url_with_headers(db, req, None).await
    }

    pub async fn probe_url_with_headers(
        &self,
        db: &Database,
        req: ProbeRequest,
        request_headers: Option<HashMap<String, String>>,
    ) -> Result<Value, ApiError> {
        let ffprobe_path = configured_ffprobe_path();
        let timeout_secs = configured_probe_timeout_secs();
        let url = req.url.trim().to_string();
        if url.is_empty() {
            return Err(ApiError::with_message(
                ErrorCode::BadRequest,
                "url is required for media-info probe",
            ));
        }

        let job_id = Uuid::new_v4().to_string();
        let queued_ms = Utc::now().timestamp_millis();
        let release_key = req
            .release_key
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("url:{job_id}"));
        let file = req
            .file
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                url.rsplit('/')
                    .next()
                    .and_then(|s| s.split('?').next())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("stream.mkv")
                    .to_string()
            });
        let path = req
            .path
            .filter(|p| MEDIA_INFO_PROBE_PATHS.contains(&p.as_str()))
            .unwrap_or_else(|| "library".to_string());
        let kind = req
            .kind
            .filter(|k| matches!(k.as_str(), "usenet" | "torrent"))
            .unwrap_or_else(|| "torrent".to_string());
        let reader = req
            .reader
            .filter(|r| matches!(r.as_str(), "engine" | "http" | "api"))
            .unwrap_or_else(|| "http".to_string());
        let origin = req
            .origin
            .filter(|o| !o.trim().is_empty())
            .unwrap_or_else(|| "local".to_string());

        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_notify = Arc::new(Notify::new());
        let job = ProbeJob {
            id: job_id.clone(),
            release_key: release_key.clone(),
            file: file.clone(),
            path: path.clone(),
            kind: kind.clone(),
            reader: reader.clone(),
            stage: "queued".to_string(),
            queued_at: queued_ms,
            started_at: None,
            bytes_read: 0,
        };
        self.jobs.insert(
            job_id.clone(),
            LiveJobEntry {
                job,
                cancelled: cancelled.clone(),
                cancel_notify: cancel_notify.clone(),
            },
        );
        let _ = self.events.send(None);

        let sem = self.semaphore_ref();
        let _permit = tokio::select! {
            _ = cancel_notify.notified() => {
                self.jobs.remove(&job_id);
                let _ = self.events.send(Some("cancelled".to_string()));
                let finished_ms = Utc::now().timestamp_millis();
                let _ = db.media_info_record_probe(
                    &job_id, &release_key, &file, &path, &kind, &reader,
                    "cancelled", Some("Cancelled before starting"),
                    queued_ms, None, finished_ms, 0, 0, None, None, &origin, req.size, req.title.as_deref(),
                ).await;
                return Ok(json!({ "id": job_id, "outcome": "cancelled" }));
            }
            p = sem.acquire_owned() => match p {
                Ok(permit) => permit,
                Err(_) => return Err(ApiError::with_message(ErrorCode::InternalServerError, "Probe semaphore closed")),
            }
        };

        let started_ms = Utc::now().timestamp_millis();
        if let Some(mut entry) = self.jobs.get_mut(&job_id) {
            entry.job.stage = "probing".to_string();
            entry.job.started_at = Some(started_ms);
        }
        let _ = self.events.send(None);

        let started = Instant::now();
        let mut cmd = Command::new(&ffprobe_path);
        if let Some(ref hdrs) = request_headers {
            if !hdrs.is_empty() {
                let raw: String = hdrs
                    .iter()
                    .map(|(k, v)| format!("{k}: {v}\r\n"))
                    .collect();
                cmd.arg("-headers").arg(raw);
            }
        }
        cmd.args([
            "-v",
            "error",
            "-print_format",
            "json",
            "-skip_frame:v",
            "nokey",
            "-show_format",
            "-show_streams",
            "-show_chapters",
            "-show_frames",
            "-show_entries",
            "frame=stream_index,side_data_list",
            "-read_intervals",
            FRAME_SAMPLE,
            &url,
        ]);
        cmd.kill_on_drop(true);

        let (outcome, err_msg, info_json, tracks_count) = tokio::select! {
            _ = cancel_notify.notified() => (
                "cancelled".to_string(),
                Some("Cancelled from dashboard".to_string()),
                None,
                None,
            ),
            _ = tokio::time::sleep(Duration::from_secs(timeout_secs)) => (
                "timeout".to_string(),
                Some(format!("ffprobe exceeded {timeout_secs}s timeout")),
                None,
                None,
            ),
            res = cmd.output() => match res {
                Ok(output) if output.status.success() => {
                    self.ffprobe_missing.store(false, Ordering::Relaxed);
                    match serde_json::from_slice::<Value>(&output.stdout) {
                        Ok(parsed) => {
                            if let Some(rec) = ffprobe_json_to_record(&parsed) {
                                let tracks = rec
                                    .get("tracks")
                                    .and_then(|t| t.as_array())
                                    .map(|a| a.len() as i64)
                                    .unwrap_or(0);
                                let oc = if configured_store_probes() {
                                    "stored"
                                } else {
                                    "applied"
                                };
                                (oc.to_string(), None, Some(rec), Some(tracks))
                            } else {
                                ("empty".to_string(), None, None, Some(0))
                            }
                        }
                        Err(e) => (
                            "failed".to_string(),
                            Some(format!("Invalid ffprobe JSON: {e}")),
                            None,
                            None,
                        ),
                    }
                }
                Ok(output) => {
                    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
                    let oc = if cancelled.load(Ordering::SeqCst) {
                        "cancelled".to_string()
                    } else {
                        "failed".to_string()
                    };
                    let msg = if stderr.is_empty() {
                        format!("ffprobe exited with status {}", output.status)
                    } else {
                        stderr
                    };
                    (oc, Some(msg), None, None)
                }
                Err(e) => {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        self.ffprobe_missing.store(true, Ordering::Relaxed);
                    }
                    (
                        "failed".to_string(),
                        Some(format!("Failed to launch ffprobe ({ffprobe_path}): {e}")),
                        None,
                        None,
                    )
                }
            },
        };

        let finished_ms = Utc::now().timestamp_millis();
        let read_ms = started.elapsed().as_millis() as i64;
        self.jobs.remove(&job_id);
        let _ = self.events.send(Some(outcome.clone()));

        let store_record = if outcome == "stored" {
            if let Some(ref rec) = info_json {
                self.insert_cache(&release_key, &file, &origin, rec.clone());
                if crate::community::sharing_enabled() {
                    let rk_c = vec![release_key.clone()];
                    let f_c = file.clone();
                    let sz_c = req.size;
                    let t_c = req.title.clone();
                    let r_c = rec.clone();
                    tokio::spawn(async move {
                        let http = reqwest::Client::new();
                        crate::community::contribute_probe(
                            &http,
                            &rk_c,
                            &f_c,
                            sz_c,
                            t_c.as_deref(),
                            &r_c,
                        )
                        .await;
                    });
                }
            }
            info_json.as_ref()
        } else {
            None
        };

        db.media_info_record_probe(
            &job_id,
            &release_key,
            &file,
            &path,
            &kind,
            &reader,
            &outcome,
            err_msg.as_deref(),
            queued_ms,
            Some(started_ms),
            finished_ms,
            read_ms,
            0,
            tracks_count,
            store_record,
            &origin,
            req.size,
            req.title.as_deref(),
        )
        .await?;

        Ok(json!({
            "id": job_id,
            "releaseKey": release_key,
            "file": file,
            "path": path,
            "kind": kind,
            "reader": reader,
            "outcome": outcome,
            "error": err_msg,
            "readMs": read_ms,
            "tracks": tracks_count,
            "info": info_json,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{Addon, PresetRef};

    #[test]
    fn normalizes_ffprobe_output_to_media_info_record() {
        let raw = json!({
            "format": { "format_name": "matroska,webm", "duration": "3600.5", "size": "10737418240", "bit_rate": "23860929" },
            "chapters": [{ "id": 0 }],
            "streams": [
                {
                    "index": 0,
                    "codec_type": "video",
                    "codec_name": "hevc",
                    "width": 3840,
                    "height": 2160,
                    "r_frame_rate": "24000/1001",
                    "pix_fmt": "yuv420p10le",
                    "color_transfer": "smpte2084",
                    "side_data_list": [{ "side_data_type": "DOVI configuration record", "dv_profile": 7, "dv_bl_signal_compatibility_id": 6 }]
                },
                {
                    "index": 1,
                    "codec_type": "audio",
                    "codec_name": "truehd",
                    "profile": "Dolby TrueHD + Dolby Atmos",
                    "channels": 8,
                    "channel_layout": "7.1",
                    "tags": { "language": "eng" },
                    "disposition": { "default": 1 }
                },
                {
                    "index": 2,
                    "codec_type": "subtitle",
                    "codec_name": "subrip",
                    "tags": { "language": "eng" }
                }
            ]
        });

        let rec = ffprobe_json_to_record(&raw).expect("media info record");
        assert_eq!(rec["reportedBy"], "ffprobe");
        assert_eq!(rec["chapters"], true);
        assert_eq!(rec["tracks"].as_array().unwrap().len(), 3);
        assert_eq!(rec["tracks"][0]["dvProfile"], 7);
        assert_eq!(rec["tracks"][0]["bitDepth"], 10);
        assert_eq!(rec["tracks"][1]["channels"], 8);

        let addon = Addon {
            instance_id: Some("test01".to_string()),
            preset: PresetRef {
                id: "test".to_string(),
                preset_type: "custom".to_string(),
                options: HashMap::new(),
            },
            manifest_url: "http://example.com/manifest.json".to_string(),
            enabled: true,
            resources: None,
            media_types: None,
            name: "Test".to_string(),
            identifier: Some("test".to_string()),
            display_identifier: None,
            timeout: 5000,
            library: None,
            format_passthrough: None,
            result_passthrough: None,
            pin_position: None,
            service_wrapped: None,
            headers: None,
            ip: None,
        };
        let mut stream: ParsedStream = serde_json::from_value(json!({
            "id": "s1",
            "type": "debrid",
            "filename": "movie.mkv",
            "addon": addon,
        }))
        .expect("parse stream");

        apply_record_to_stream(&mut stream, &rec, "local");
        let pf = stream.parsed_file.expect("parsed_file populated");
        assert_eq!(pf.media_info_source.as_deref(), Some("local"));
        assert_eq!(pf.resolution.as_deref(), Some("2160p"));
        assert_eq!(pf.encode.as_deref(), Some("HEVC"));
        assert!(pf.visual_tags.contains(&"DV".to_string()));
        assert!(pf.visual_tags.contains(&"HDR10".to_string()));
        assert!(pf.audio_tags.contains(&"TrueHD".to_string()));
        assert!(pf.audio_tags.contains(&"Atmos".to_string()));
        assert!(pf.audio_channels.contains(&"7.1".to_string()));
        assert!(pf.languages.contains(&"English".to_string()));
    }

    #[test]
    fn converts_stremthru_wire_media_info() {
        let wire = json!({
            "video": { "codec": "h264", "w": 1920, "h": 1080, "hdr": [] },
            "audio": [{ "codec": "eac3", "lang": "eng", "ch": 6 }],
            "subtitle": [{ "codec": "ass", "lang": "jpn" }],
            "format": { "n": "matroska", "dur": 120000000000.0, "s": 12345, "br": 9000 },
            "has_chapters": true
        });
        let rec = from_wire_media_info(&wire).expect("stremthru record");
        assert_eq!(rec["reportedBy"], "stremthru");
        assert_eq!(rec["duration"], 120.0);
        assert_eq!(rec["tracks"].as_array().unwrap().len(), 3);
    }
}
