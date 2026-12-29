use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use chrono::Utc;
use dashmap::DashMap;
use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::db::Database;

const DEFAULT_COMMUNITY_URL: &str = "https://community.aiostreams.org";
const PACK_FORMAT: u8 = 2;
const MAX_INFLATED_BYTES: usize = 4 * 1024 * 1024;
const MAX_RELEASES_PER_BATCH: usize = 500;
const MAX_CALL_BYTES: usize = 2 * 1024 * 1024;

static PACK_DICT: Lazy<Vec<u8>> = Lazy::new(|| {
    let base_parts = [
        json!({"container":"mov,mp4,m4a,3gp,3g2,mj2","duration":2722.47,"size":1840123456_u64,"bitrate":5407321,"chapters":false}),
        json!({"container":"matroska,webm","chapters":true,"tracks":[]}),
        json!({"index":0,"codec":"h264","profile":"High","bitrate":5000000,"default":true,"type":"video","width":1920,"height":1080,"fps":23.976023976023978,"avgFps":23.976023976023978,"bitDepth":8,"pixelFormat":"yuv420p","colorPrimaries":"bt709","colorRange":"tv","colorSpace":"bt709","colorTransfer":"bt709","aspectRatio":"16:9","codecTag":"avc1","level":41,"refFrames":4,"interlaced":false}),
        json!({"index":0,"codec":"hevc","profile":"Main 10","default":true,"type":"video","width":3840,"height":2160,"fps":24,"avgFps":24,"bitDepth":10,"pixelFormat":"yuv420p10le","colorPrimaries":"bt2020","colorRange":"tv","colorSpace":"bt2020nc","colorTransfer":"smpte2084","aspectRatio":"16:9","level":153,"refFrames":1,"interlaced":false,"dvProfile":8,"dvLevel":6,"hdr10Plus":true}),
        json!({"index":1,"codec":"truehd","profile":"Dolby TrueHD + Dolby Atmos","language":"eng","default":true,"type":"audio","channels":8,"channelLayout":"7.1","sampleRate":48000}),
        json!({"index":2,"codec":"dts","profile":"DTS-HD MA","language":"eng","title":"Commentary","commentary":true,"type":"audio","channels":6,"channelLayout":"5.1(side)","sampleRate":48000}),
        json!({"index":3,"codec":"eac3","profile":"Dolby Digital Plus + Dolby Atmos","language":"spa","title":"Latin American","bitrate":640000,"type":"audio","channels":6,"channelLayout":"5.1(side)","sampleRate":48000}),
        json!({"index":4,"codec":"ac3","language":"fre","bitrate":384000,"type":"audio","channels":2,"channelLayout":"stereo","sampleRate":48000}),
        json!({"index":5,"codec":"aac","profile":"LC","language":"jpn","type":"audio","channels":2,"channelLayout":"stereo","sampleRate":48000}),
        json!({"index":6,"codec":"hdmv_pgs_subtitle","language":"eng","title":"SDH","bitrate":41234,"hearingImpaired":true,"type":"subtitle"}),
        json!({"index":7,"codec":"subrip","language":"eng","title":"Forced","forced":true,"type":"subtitle"}),
        json!({"index":8,"codec":"subrip","language":"por","title":"Brazilian","type":"subtitle"}),
    ];
    let sub_langs = [
        "eng", "spa", "fre", "ger", "ita", "por", "dut", "pol", "cze", "hun", "rum", "gre",
        "tur", "swe", "dan", "nor", "fin", "rus", "ukr", "heb", "ara", "hin", "tha", "vie",
        "ind", "may", "kor", "jpn", "chi",
    ];
    let mut joined = base_parts
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join(",");
    for (i, lang) in sub_langs.iter().enumerate() {
        let codec = if i % 2 == 1 { "subrip" } else { "hdmv_pgs_subtitle" };
        let sub = json!({
            "index": 9 + i,
            "codec": codec,
            "language": lang,
            "type": "subtitle"
        });
        joined.push(',');
        joined.push_str(&sub.to_string());
    }
    let pack_fields = r#"{"minors":[1],"names":["","records":[{"bitrate":,"chapters":false,"container":"matroska","duration":,"tracks":[{"codec":"","releaseFiles":1,"sizes":[],"sources":["probe","stremthru"],"title":"","versions":[1]"#;
    joined.push_str(pack_fields);
    let bytes = joined.into_bytes();
    if bytes.len() > 32768 {
        bytes[bytes.len() - 32768..].to_vec()
    } else {
        bytes
    }
});

#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredShareStatus {
    pub running: bool,
    pub releases: usize,
    pub files: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
struct RemotePackCacheEntry {
    files: Vec<(String, Value)>,
    expires_at: Instant,
}

static REMOTE_CACHE: Lazy<DashMap<String, RemotePackCacheEntry>> = Lazy::new(DashMap::new);
static STORED_SHARE: Lazy<Mutex<StoredShareStatus>> =
    Lazy::new(|| Mutex::new(StoredShareStatus::default()));
static SHARE_REFUSED_UNTIL: Lazy<Mutex<Option<(String, Instant)>>> = Lazy::new(|| Mutex::new(None));

fn env_opt(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().trim_matches('"').trim_matches('\'').to_string())
        .filter(|s| !s.is_empty())
}

pub fn community_url() -> Option<String> {
    match std::env::var("COMMUNITY_URL") {
        Ok(raw) => {
            let trimmed = raw.trim().trim_matches('"').trim_matches('\'').trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.trim_end_matches('/').to_string())
            }
        }
        Err(_) => Some(DEFAULT_COMMUNITY_URL.to_string()),
    }
}

pub fn community_trust() -> bool {
    match env_opt("COMMUNITY_TRUST") {
        Some(v) => !matches!(v.to_ascii_lowercase().as_str(), "false" | "0" | "no"),
        None => true,
    }
}

pub fn community_media_info_lookups() -> bool {
    match env_opt("COMMUNITY_MEDIA_INFO_LOOKUPS") {
        Some(v) => matches!(v.to_ascii_lowercase().as_str(), "true" | "1" | "yes"),
        None => false,
    }
}

pub fn community_instance_token() -> Option<String> {
    env_opt("COMMUNITY_INSTANCE_TOKEN")
}

pub fn community_listing_token() -> Option<String> {
    env_opt("COMMUNITY_LISTING_TOKEN")
}

pub fn lookup_host() -> Option<String> {
    if !community_media_info_lookups() {
        return None;
    }
    let url = community_url()?;
    reqwest::Url::parse(&url)
        .ok()
        .and_then(|u| u.host_str().map(str::to_string))
}

pub fn sharing_enabled() -> bool {
    let Some(token) = community_instance_token() else {
        return false;
    };
    if community_url().is_none() {
        return false;
    }
    if let Ok(guard) = SHARE_REFUSED_UNTIL.lock() {
        if let Some((ref refused_tok, until)) = *guard {
            if refused_tok == &token && Instant::now() < until {
                return false;
            }
        }
    }
    true
}

pub fn stored_share_status() -> StoredShareStatus {
    STORED_SHARE
        .lock()
        .map(|g| g.clone())
        .unwrap_or_default()
}

pub fn encode_pack(
    title: Option<&str>,
    release_files: i64,
    files: &[(String, Option<i64>, &str, &Value)],
) -> Option<String> {
    if files.is_empty() {
        return None;
    }
    let names: Vec<&str> = files.iter().map(|(n, _, _, _)| n.as_str()).collect();
    let sizes: Vec<Option<i64>> = files.iter().map(|(_, s, _, _)| *s).collect();
    let sources: Vec<&str> = files.iter().map(|(_, _, src, _)| *src).collect();
    let versions: Vec<i64> = vec![1; files.len()];
    let minors: Vec<i64> = vec![1; files.len()];
    let records: Vec<Value> = files.iter().map(|(_, _, _, rec)| (*rec).clone()).collect();
    let payload = json!({
        "minors": minors,
        "names": names,
        "records": records,
        "releaseFiles": release_files.max(1),
        "sizes": sizes,
        "sources": sources,
        "title": title,
        "versions": versions,
    })
    .to_string();

    let mut comp = Compress::new(Compression::default(), false);
    if comp.set_dictionary(&PACK_DICT).is_err() {
        return None;
    }
    let mut compressed = Vec::with_capacity(payload.len() / 2 + 32);
    compressed.push(PACK_FORMAT);
    let mut in_pos = 0usize;
    let in_bytes = payload.as_bytes();
    loop {
        let prev_in = comp.total_in();
        let prev_out = comp.total_out();
        let res = comp.compress_vec(&in_bytes[in_pos..], &mut compressed, FlushCompress::Finish);
        in_pos += (comp.total_in() - prev_in) as usize;
        match res {
            Ok(Status::StreamEnd) => break,
            Ok(Status::Ok) | Ok(Status::BufError) => {
                if comp.total_out() == prev_out && in_pos >= in_bytes.len() {
                    compressed.reserve(1024);
                }
                if compressed.len() > MAX_INFLATED_BYTES {
                    return None;
                }
            }
            Err(_) => return None,
        }
    }
    Some(B64.encode(compressed))
}

pub type DecodedPack = (Option<String>, Vec<(String, Value)>);

pub fn decode_pack(pack_b64: &str) -> Option<DecodedPack> {
    let bytes = B64.decode(pack_b64).ok()?;
    if bytes.first().copied() != Some(PACK_FORMAT) || bytes.len() < 2 {
        return None;
    }
    let mut decomp = Decompress::new(false);
    let mut out = Vec::with_capacity(1024);
    let mut pos = 1usize;
    let raw = &bytes[..];
    loop {
        let prev_in = decomp.total_in();
        match decomp.decompress_vec(&raw[pos..], &mut out, FlushDecompress::Finish) {
            Ok(Status::StreamEnd) => break,
            Ok(Status::Ok) | Ok(Status::BufError) => {
                pos += (decomp.total_in() - prev_in) as usize;
                if out.len() >= MAX_INFLATED_BYTES {
                    return None;
                }
                out.reserve(4096);
                if pos >= raw.len() && decomp.total_in() == prev_in {
                    break;
                }
            }
            Err(e) => {
                if e.needs_dictionary().is_some() && decomp.set_dictionary(&PACK_DICT).is_ok() {
                    continue;
                }
                return None;
            }
        }
    }
    let parsed: Value = serde_json::from_slice(&out).ok()?;
    let title = parsed
        .get("title")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let names = parsed.get("names")?.as_array()?;
    let records = parsed.get("records")?.as_array()?;
    let mut resolved_records: Vec<Value> = Vec::with_capacity(records.len());
    for rec in records {
        if let Some(mut obj) = rec.as_object().cloned() {
            if let Some(idx) = obj.get("tracks").and_then(|t| t.as_u64()) {
                if let Some(earlier) = resolved_records
                    .get(idx as usize)
                    .and_then(|r| r.get("tracks"))
                    .cloned()
                {
                    obj.insert("tracks".to_string(), earlier);
                }
            }
            resolved_records.push(Value::Object(obj));
        } else {
            resolved_records.push(rec.clone());
        }
    }
    let mut files = Vec::new();
    for (i, name_val) in names.iter().enumerate() {
        let Some(name) = name_val.as_str() else {
            continue;
        };
        if let Some(rec) = resolved_records.get(i) {
            files.push((name.to_string(), rec.clone()));
        }
    }
    Some((title, files))
}

#[derive(Debug, Deserialize)]
struct LookupResponse {
    packs: Vec<LookupPackItem>,
}

#[derive(Debug, Deserialize)]
struct LookupPackItem {
    keys: Vec<String>,
    pack: String,
}

pub async fn lookup_keys(
    http: &reqwest::Client,
    keys: &[String],
) -> Vec<(String, String, Value)> {
    if !community_media_info_lookups() || keys.is_empty() {
        return Vec::new();
    }
    let Some(base) = community_url() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut missing = Vec::new();
    let now = Instant::now();
    for k in keys {
        if let Some(entry) = REMOTE_CACHE.get(k) {
            if entry.expires_at > now {
                for (file, info) in &entry.files {
                    out.push((k.clone(), file.clone(), info.clone()));
                }
                continue;
            }
        }
        if missing.len() < 100 && !missing.contains(k) {
            missing.push(k.clone());
        }
    }
    if missing.is_empty() {
        return out;
    }

    let url = format!("{base}/v1/media-info/lookup");
    let Ok(resp) = http
        .post(&url)
        .json(&json!({ "keys": missing }))
        .timeout(Duration::from_secs(3))
        .send()
        .await
    else {
        return out;
    };
    if !resp.status().is_success() {
        return out;
    }
    let Ok(parsed) = resp.json::<LookupResponse>().await else {
        return out;
    };
    let mut seen_hits = std::collections::HashSet::new();
    for item in parsed.packs {
        let Some((_, files)) = decode_pack(&item.pack) else {
            continue;
        };
        for k in item.keys {
            seen_hits.insert(k.clone());
            REMOTE_CACHE.insert(
                k.clone(),
                RemotePackCacheEntry {
                    files: files.clone(),
                    expires_at: Instant::now() + Duration::from_secs(6 * 3600),
                },
            );
            for (file, info) in &files {
                out.push((k.clone(), file.clone(), info.clone()));
            }
        }
    }
    for k in missing {
        if !seen_hits.contains(&k) {
            REMOTE_CACHE.insert(
                k,
                RemotePackCacheEntry {
                    files: Vec::new(),
                    expires_at: Instant::now() + Duration::from_secs(3600),
                },
            );
        }
    }
    out
}

pub async fn contribute_probe(
    http: &reqwest::Client,
    release_keys: &[String],
    file: &str,
    size: Option<i64>,
    title: Option<&str>,
    record: &Value,
) {
    if !sharing_enabled() || release_keys.is_empty() {
        return;
    }
    let Some(base) = community_url() else {
        return;
    };
    let Some(token) = community_instance_token() else {
        return;
    };
    let files = [(file.to_string(), size, "probe", record)];
    let Some(pack) = encode_pack(title, 1, &files) else {
        return;
    };
    let url = format!("{base}/v1/media-info/contribute");
    if let Ok(resp) = http
        .post(&url)
        .bearer_auth(&token)
        .json(&json!({ "releases": [{ "keys": release_keys, "pack": pack }] }))
        .timeout(Duration::from_secs(30))
        .send()
        .await
    {
        if matches!(resp.status().as_u16(), 401 | 403) {
            if let Ok(mut guard) = SHARE_REFUSED_UNTIL.lock() {
                *guard = Some((token, Instant::now() + Duration::from_secs(3600)));
            }
        }
    }
}

pub fn start_share_stored(db: Database, http: reqwest::Client) -> bool {
    if !sharing_enabled() {
        return false;
    }
    {
        let Ok(mut status) = STORED_SHARE.lock() else {
            return false;
        };
        if status.running {
            return false;
        }
        *status = StoredShareStatus {
            running: true,
            releases: 0,
            files: 0,
            finished_at: None,
            error: None,
        };
    }

    tokio::spawn(async move {
        let mut error_msg: Option<String> = None;
        let base = match community_url() {
            Some(b) => b,
            None => {
                if let Ok(mut s) = STORED_SHARE.lock() {
                    s.running = false;
                    s.finished_at = Some(Utc::now().timestamp_millis());
                }
                return;
            }
        };
        let token = match community_instance_token() {
            Some(t) => t,
            None => {
                if let Ok(mut s) = STORED_SHARE.lock() {
                    s.running = false;
                    s.finished_at = Some(Utc::now().timestamp_millis());
                }
                return;
            }
        };

        let mut after = String::new();
        loop {
            let rows = match db.media_info_share_batch(&after, 500).await {
                Ok(r) => r,
                Err(e) => {
                    error_msg = Some(e.message);
                    break;
                }
            };
            if rows.is_empty() {
                break;
            }
            if let Some(last) = rows.last() {
                after = last.0.clone();
            }
            let mut batch: Vec<Value> = Vec::new();
            let mut bytes = 0usize;
            for (rk, file, origin, size, title, rf, info) in rows {
                let src = if origin == "stremthru" {
                    "stremthru"
                } else {
                    "probe"
                };
                let files = [(file, size, src, &info)];
                if let Some(pack) = encode_pack(title.as_deref(), rf, &files) {
                    if batch.len() >= MAX_RELEASES_PER_BATCH
                        || (!batch.is_empty() && bytes + pack.len() > MAX_CALL_BYTES)
                    {
                        let url = format!("{base}/v1/media-info/contribute");
                        if let Err(e) = post_contribute(&http, &url, &token, &batch).await {
                            error_msg = Some(e);
                            break;
                        }
                        if let Ok(mut st) = STORED_SHARE.lock() {
                            st.releases += batch.len();
                            st.files += batch.len();
                        }
                        batch.clear();
                        bytes = 0;
                    }
                    bytes += pack.len();
                    batch.push(json!({ "keys": [rk], "pack": pack }));
                }
            }
            if error_msg.is_some() {
                break;
            }
            if !batch.is_empty() {
                let url = format!("{base}/v1/media-info/contribute");
                if let Err(e) = post_contribute(&http, &url, &token, &batch).await {
                    error_msg = Some(e);
                    break;
                }
                if let Ok(mut st) = STORED_SHARE.lock() {
                    st.releases += batch.len();
                    st.files += batch.len();
                }
            }
        }

        if let Ok(mut st) = STORED_SHARE.lock() {
            st.running = false;
            st.finished_at = Some(Utc::now().timestamp_millis());
            st.error = error_msg;
        }
    });
    true
}

async fn post_contribute(
    http: &reqwest::Client,
    url: &str,
    token: &str,
    releases: &[Value],
) -> Result<(), String> {
    let resp = http
        .post(url)
        .bearer_auth(token)
        .json(&json!({ "releases": releases }))
        .timeout(Duration::from_secs(30))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if matches!(resp.status().as_u16(), 401 | 403) {
        if let Ok(mut guard) = SHARE_REFUSED_UNTIL.lock() {
            *guard = Some((
                token.to_string(),
                Instant::now() + Duration::from_secs(3600),
            ));
        }
        return Err(format!("Community site refused share ({})", resp.status()));
    }
    if !resp.status().is_success() {
        return Err(format!("Community site answered {}", resp.status()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_dictionary_pack() {
        let rec = json!({
            "container": "matroska,webm",
            "duration": 3600.0,
            "chapters": true,
            "tracks": [
                { "index": 0, "type": "video", "codec": "hevc", "width": 3840, "height": 2160 },
                { "index": 1, "type": "audio", "codec": "truehd", "language": "eng", "channels": 8 }
            ],
            "reportedBy": "ffprobe"
        });
        let files = [("movie.mkv".to_string(), Some(10_000_000), "probe", &rec)];
        let encoded = encode_pack(Some("Movie (2024)"), 1, &files).expect("encode pack");
        let (title, decoded_files) = decode_pack(&encoded).expect("decode pack");
        assert_eq!(title.as_deref(), Some("Movie (2024)"));
        assert_eq!(decoded_files.len(), 1);
        assert_eq!(decoded_files[0].0, "movie.mkv");
        assert_eq!(decoded_files[0].1["tracks"][0]["codec"], "hevc");
    }
}
