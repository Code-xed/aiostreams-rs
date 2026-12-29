use chrono::Utc;
use dashmap::DashMap;
use once_cell::sync::Lazy;
use quick_xml::events::Event;
use quick_xml::Reader;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::error::{ApiError, ErrorCode};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NzbSegment {
    pub number: u32,
    pub bytes: u64,
    pub message_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NzbFile {
    pub subject: String,
    pub name: String,
    pub groups: Vec<String>,
    pub segments: Vec<NzbSegment>,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedNzb {
    pub nzb_hash: String,
    pub name: String,
    pub total_bytes: u64,
    pub files: Vec<NzbFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentFileInfo {
    pub path: String,
    pub name: String,
    pub size: u64,
    #[serde(default)]
    pub offset: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedTorrent {
    pub info_hash: String,
    pub name: String,
    pub total_bytes: u64,
    pub is_private: bool,
    #[serde(default)]
    pub piece_length: u64,
    #[serde(default)]
    pub pieces_hex: String,
    #[serde(default)]
    pub trackers: Vec<String>,
    pub files: Vec<TorrentFileInfo>,
}

#[derive(Debug, Clone)]
pub struct UsenetSample {
    pub at_ms: i64,
    pub bytes: u64,
    pub articles: u64,
    pub errors: u64,
}

pub struct UsenetMetrics {
    pub total_articles: AtomicU64,
    pub total_bytes: AtomicU64,
    pub total_errors: AtomicU64,
    pub total_missing: AtomicU64,
    pub peak_bps: AtomicU64,
    pub provider_latency_sum_ms: AtomicU64,
    pub provider_latency_count: AtomicU64,
    samples: Mutex<VecDeque<UsenetSample>>,
    pub provider_errors: DashMap<String, String>,
    pub provider_last_ok_ms: DashMap<String, i64>,
}

pub static USENET_METRICS: Lazy<UsenetMetrics> = Lazy::new(|| UsenetMetrics {
    total_articles: AtomicU64::new(0),
    total_bytes: AtomicU64::new(0),
    total_errors: AtomicU64::new(0),
    total_missing: AtomicU64::new(0),
    peak_bps: AtomicU64::new(0),
    provider_latency_sum_ms: AtomicU64::new(0),
    provider_latency_count: AtomicU64::new(0),
    samples: Mutex::new(VecDeque::with_capacity(128)),
    provider_errors: DashMap::new(),
    provider_last_ok_ms: DashMap::new(),
});

impl UsenetMetrics {
    pub fn record(&self, bytes: u64, articles: u64, errors: u64, missing: u64, latency_ms: u64) {
        self.total_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.total_articles.fetch_add(articles, Ordering::Relaxed);
        self.total_errors.fetch_add(errors, Ordering::Relaxed);
        self.total_missing.fetch_add(missing, Ordering::Relaxed);
        if latency_ms > 0 {
            self.provider_latency_sum_ms
                .fetch_add(latency_ms, Ordering::Relaxed);
            self.provider_latency_count.fetch_add(1, Ordering::Relaxed);
        }
        let now_ms = Utc::now().timestamp_millis();
        if let Ok(mut guard) = self.samples.lock() {
            guard.push_back(UsenetSample {
                at_ms: now_ms,
                bytes,
                articles,
                errors,
            });
            let cutoff = now_ms - 65_000;
            while guard.front().is_some_and(|s| s.at_ms < cutoff) {
                guard.pop_front();
            }
            let recent_bytes: u64 = guard
                .iter()
                .filter(|s| s.at_ms >= now_ms - 3_000)
                .map(|s| s.bytes)
                .sum();
            let bps = recent_bytes / 3;
            let prev = self.peak_bps.load(Ordering::Relaxed);
            if bps > prev {
                self.peak_bps.store(bps, Ordering::Relaxed);
            }
        }
    }

    pub fn live_rates(&self) -> (u64, u64, u64, u64, u64) {
        let now_ms = Utc::now().timestamp_millis();
        let mut bps_3s = 0u64;
        let mut articles_1m = 0u64;
        let mut errors_1m = 0u64;
        let mut bytes_1m = 0u64;
        if let Ok(guard) = self.samples.lock() {
            for s in guard.iter() {
                if s.at_ms >= now_ms - 60_000 {
                    articles_1m += s.articles;
                    errors_1m += s.errors;
                    bytes_1m += s.bytes;
                }
                if s.at_ms >= now_ms - 3_000 {
                    bps_3s += s.bytes;
                }
            }
        }
        (
            bps_3s / 3,
            self.peak_bps.load(Ordering::Relaxed),
            articles_1m,
            errors_1m,
            bytes_1m,
        )
    }

    pub fn reset(&self) {
        self.total_articles.store(0, Ordering::Relaxed);
        self.total_bytes.store(0, Ordering::Relaxed);
        self.total_errors.store(0, Ordering::Relaxed);
        self.total_missing.store(0, Ordering::Relaxed);
        self.peak_bps.store(0, Ordering::Relaxed);
        self.provider_latency_sum_ms.store(0, Ordering::Relaxed);
        self.provider_latency_count.store(0, Ordering::Relaxed);
        if let Ok(mut guard) = self.samples.lock() {
            guard.clear();
        }
    }
}

fn subject_filename(subject: &str) -> Option<String> {
    if let Some(first_q) = subject.find('"') {
        if let Some(end_q) = subject[first_q + 1..].find('"') {
            let candidate = subject[first_q + 1..first_q + 1 + end_q].trim();
            if !candidate.is_empty() {
                return Some(candidate.to_string());
            }
        }
    }
    let clean = subject.split_whitespace().last().unwrap_or(subject).trim();
    (!clean.is_empty()).then(|| clean.to_string())
}

pub fn parse_nzb_xml(xml: &str) -> Result<ParsedNzb, ApiError> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();

    let mut files: Vec<NzbFile> = Vec::new();
    let mut cur_subject = String::new();
    let mut cur_groups: Vec<String> = Vec::new();
    let mut cur_segments: Vec<NzbSegment> = Vec::new();
    let mut cur_seg_num = 0u32;
    let mut cur_seg_bytes = 0u64;
    let mut in_file = false;
    let mut in_group = false;
    let mut in_segment = false;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => match e.name().as_ref() {
                b"file" => {
                    in_file = true;
                    cur_subject.clear();
                    cur_groups.clear();
                    cur_segments.clear();
                    for attr in e.attributes().flatten() {
                        if attr.key.as_ref() == b"subject" {
                            if let Ok(val) = attr.unescape_value() {
                                cur_subject = val.into_owned();
                            }
                        }
                    }
                }
                b"group" if in_file => {
                    in_group = true;
                }
                b"segment" if in_file => {
                    in_segment = true;
                    cur_seg_num = 0;
                    cur_seg_bytes = 0;
                    for attr in e.attributes().flatten() {
                        match attr.key.as_ref() {
                            b"number" => {
                                if let Ok(v) = attr.unescape_value() {
                                    cur_seg_num = v.parse().unwrap_or(0);
                                }
                            }
                            b"bytes" => {
                                if let Ok(v) = attr.unescape_value() {
                                    cur_seg_bytes = v.parse().unwrap_or(0);
                                }
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            },
            Ok(Event::Text(t)) => {
                if let Ok(txt) = t.unescape() {
                    let s = txt.trim().to_string();
                    if in_group && !s.is_empty() {
                        cur_groups.push(s);
                    } else if in_segment && !s.is_empty() {
                        cur_segments.push(NzbSegment {
                            number: cur_seg_num,
                            bytes: cur_seg_bytes,
                            message_id: s,
                        });
                    }
                }
            }
            Ok(Event::End(e)) => match e.name().as_ref() {
                b"group" => in_group = false,
                b"segment" => in_segment = false,
                b"file" if in_file => {
                    in_file = false;
                    cur_segments.sort_unstable_by_key(|s| s.number);
                    let total_bytes: u64 = cur_segments.iter().map(|s| s.bytes).sum();
                    let name = subject_filename(&cur_subject)
                        .unwrap_or_else(|| format!("file_{}.bin", files.len() + 1));
                    files.push(NzbFile {
                        subject: cur_subject.clone(),
                        name,
                        groups: cur_groups.clone(),
                        segments: cur_segments.clone(),
                        total_bytes,
                    });
                }
                _ => {}
            },
            Ok(Event::Eof) => break,
            Err(e) => {
                return Err(ApiError::with_message(
                    ErrorCode::BadRequest,
                    format!("Invalid NZB XML: {e}"),
                ))
            }
            _ => {}
        }
        buf.clear();
    }

    if files.is_empty() {
        return Err(ApiError::with_message(
            ErrorCode::BadRequest,
            "NZB contains no files",
        ));
    }

    let mut hasher = Sha256::new();
    for f in &files {
        for seg in &f.segments {
            hasher.update(seg.message_id.as_bytes());
            hasher.update(b"\n");
        }
    }
    let hex_digest = hex::encode(hasher.finalize());
    let nzb_hash = hex_digest[..40].to_string();
    let total_bytes: u64 = files.iter().map(|f| f.total_bytes).sum();
    let primary_name = files
        .iter()
        .max_by_key(|f| f.total_bytes)
        .map(|f| f.name.clone())
        .unwrap_or_else(|| "nzb-release".to_string());

    Ok(ParsedNzb {
        nzb_hash,
        name: primary_name,
        total_bytes,
        files,
    })
}

pub fn yenc_decode(raw: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(raw.len());
    let mut in_body = false;
    let mut escaped = false;
    for line in raw.split(|&b| b == b'\n') {
        let trimmed = line.strip_suffix(b"\r").unwrap_or(line);
        if trimmed.starts_with(b"=ybegin ") {
            in_body = true;
            continue;
        }
        if trimmed.starts_with(b"=ypart ") {
            in_body = true;
            continue;
        }
        if trimmed.starts_with(b"=yend ") {
            break;
        }
        if !in_body {
            continue;
        }
        let unstuffed = if trimmed.starts_with(b"..") {
            &trimmed[1..]
        } else {
            trimmed
        };
        for &b in unstuffed {
            if escaped {
                out.push(b.wrapping_sub(64).wrapping_sub(42));
                escaped = false;
            } else if b == b'=' {
                escaped = true;
            } else {
                out.push(b.wrapping_sub(42));
            }
        }
    }
    (!out.is_empty()).then_some(out)
}

fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x67452301;
    let mut h1: u32 = 0xEFCDAB89;
    let mut h2: u32 = 0x98BADCFE;
    let mut h3: u32 = 0x10325476;
    let mut h4: u32 = 0xC3D2E1F0;

    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }
    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(&h0.to_be_bytes());
    out[4..8].copy_from_slice(&h1.to_be_bytes());
    out[8..12].copy_from_slice(&h2.to_be_bytes());
    out[12..16].copy_from_slice(&h3.to_be_bytes());
    out[16..20].copy_from_slice(&h4.to_be_bytes());
    out
}

#[derive(Debug, Clone)]
enum Bencode {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<Bencode>),
    Dict(Vec<(Vec<u8>, Bencode)>),
}

fn parse_bencode(data: &[u8], pos: &mut usize) -> Option<(Bencode, usize, usize)> {
    let start = *pos;
    let first = *data.get(*pos)?;
    match first {
        b'i' => {
            *pos += 1;
            let rel_end = data[*pos..].iter().position(|&b| b == b'e')?;
            let s = std::str::from_utf8(&data[*pos..*pos + rel_end]).ok()?;
            let n = s.parse::<i64>().ok()?;
            *pos += rel_end + 1;
            Some((Bencode::Int(n), start, *pos))
        }
        b'l' => {
            *pos += 1;
            let mut items = Vec::new();
            while *data.get(*pos)? != b'e' {
                items.push(parse_bencode(data, pos)?.0);
            }
            *pos += 1;
            Some((Bencode::List(items), start, *pos))
        }
        b'd' => {
            *pos += 1;
            let mut pairs = Vec::new();
            while *data.get(*pos)? != b'e' {
                let (Bencode::Bytes(k), _, _) = parse_bencode(data, pos)? else {
                    return None;
                };
                let (v, _, _) = parse_bencode(data, pos)?;
                pairs.push((k, v));
            }
            *pos += 1;
            Some((Bencode::Dict(pairs), start, *pos))
        }
        b'0'..=b'9' => {
            let colon = data[*pos..].iter().position(|&b| b == b':')?;
            let len_s = std::str::from_utf8(&data[*pos..*pos + colon]).ok()?;
            let len = len_s.parse::<usize>().ok()?;
            *pos += colon + 1;
            if *pos + len > data.len() {
                return None;
            }
            let bytes = data[*pos..*pos + len].to_vec();
            *pos += len;
            Some((Bencode::Bytes(bytes), start, *pos))
        }
        _ => None,
    }
}

fn dict_get<'a>(pairs: &'a [(Vec<u8>, Bencode)], key: &[u8]) -> Option<&'a Bencode> {
    pairs.iter().find(|(k, _)| k.as_slice() == key).map(|(_, v)| v)
}

pub fn parse_torrent_bytes(bytes: &[u8]) -> Result<ParsedTorrent, ApiError> {
    let mut pos = 0usize;
    let Some((Bencode::Dict(root), _, _)) = parse_bencode(bytes, &mut pos) else {
        return Err(ApiError::with_message(
            ErrorCode::BadRequest,
            "Invalid .torrent bencode data",
        ));
    };

    // Locate exact raw `info` slice inside top-level dictionary for SHA-1 infohash
    let mut info_pos = 1usize;
    let mut info_slice: Option<&[u8]> = None;
    let mut info_dict: Option<Vec<(Vec<u8>, Bencode)>> = None;
    while info_pos < bytes.len() && bytes[info_pos] != b'e' {
        let (Bencode::Bytes(k), _, _) = parse_bencode(bytes, &mut info_pos).ok_or_else(|| {
            ApiError::with_message(ErrorCode::BadRequest, "Malformed .torrent keys")
        })?
        else {
            break;
        };
        let (val, vs, ve) = parse_bencode(bytes, &mut info_pos).ok_or_else(|| {
            ApiError::with_message(ErrorCode::BadRequest, "Malformed .torrent values")
        })?;
        if k.as_slice() == b"info" {
            info_slice = Some(&bytes[vs..ve]);
            if let Bencode::Dict(d) = val {
                info_dict = Some(d);
            }
            break;
        }
    }

    let Some(raw_info) = info_slice else {
        return Err(ApiError::with_message(
            ErrorCode::BadRequest,
            "Torrent missing info dictionary",
        ));
    };
    let Some(info) = info_dict.or_else(|| match dict_get(&root, b"info") {
        Some(Bencode::Dict(d)) => Some(d.clone()),
        _ => None,
    }) else {
        return Err(ApiError::with_message(
            ErrorCode::BadRequest,
            "Torrent info section is not a dictionary",
        ));
    };

    let info_hash = hex::encode(sha1_digest(raw_info));
    let name = match dict_get(&info, b"name") {
        Some(Bencode::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
        _ => info_hash.clone(),
    };
    let is_private = matches!(dict_get(&info, b"private"), Some(Bencode::Int(1)));
    let piece_length = match dict_get(&info, b"piece length") {
        Some(Bencode::Int(n)) if *n > 0 => *n as u64,
        _ => 262_144,
    };
    let pieces_hex = match dict_get(&info, b"pieces") {
        Some(Bencode::Bytes(b)) => hex::encode(b),
        _ => String::new(),
    };

    let mut trackers = Vec::new();
    if let Some(Bencode::Bytes(ann)) = dict_get(&root, b"announce") {
        let u = String::from_utf8_lossy(ann).trim().to_string();
        if !u.is_empty() {
            trackers.push(u);
        }
    }
    if let Some(Bencode::List(tiers)) = dict_get(&root, b"announce-list") {
        for tier in tiers {
            if let Bencode::List(urls) = tier {
                for u in urls {
                    if let Bencode::Bytes(b) = u {
                        let s = String::from_utf8_lossy(b).trim().to_string();
                        if !s.is_empty() && !trackers.contains(&s) {
                            trackers.push(s);
                        }
                    }
                }
            }
        }
    }

    let mut files = Vec::new();
    let mut total_bytes = 0u64;
    if let Some(Bencode::List(list)) = dict_get(&info, b"files") {
        for entry in list {
            if let Bencode::Dict(fdict) = entry {
                let sz = match dict_get(fdict, b"length") {
                    Some(Bencode::Int(n)) if *n >= 0 => *n as u64,
                    _ => 0,
                };
                let parts: Vec<String> = match dict_get(fdict, b"path") {
                    Some(Bencode::List(ps)) => ps
                        .iter()
                        .filter_map(|p| match p {
                            Bencode::Bytes(b) => Some(String::from_utf8_lossy(b).into_owned()),
                            _ => None,
                        })
                        .collect(),
                    _ => Vec::new(),
                };
                let rel_path = parts.join("/");
                let fname = parts.last().cloned().unwrap_or_else(|| name.clone());
                let file_offset = total_bytes;
                total_bytes += sz;
                files.push(TorrentFileInfo {
                    path: rel_path,
                    name: fname,
                    size: sz,
                    offset: file_offset,
                });
            }
        }
    } else if let Some(Bencode::Int(len)) = dict_get(&info, b"length") {
        let sz = (*len).max(0) as u64;
        total_bytes = sz;
        files.push(TorrentFileInfo {
            path: name.clone(),
            name: name.clone(),
            size: sz,
            offset: 0,
        });
    }

    Ok(ParsedTorrent {
        info_hash,
        name,
        total_bytes,
        is_private,
        piece_length,
        pieces_hex,
        trackers,
        files,
    })
}

pub fn parse_magnet_trackers(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(url) = reqwest::Url::parse(input.trim()) {
        for (k, v) in url.query_pairs() {
            if k == "tr" {
                let tr = v.trim().to_string();
                if !tr.is_empty() && !out.contains(&tr) {
                    out.push(tr);
                }
            }
        }
    }
    out
}

pub fn parse_magnet_uri(input: &str) -> Option<(String, Option<String>)> {
    let trimmed = input.trim();
    if trimmed.len() == 40 && trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        return Some((trimmed.to_ascii_lowercase(), None));
    }
    let url = reqwest::Url::parse(trimmed).ok()?;
    if url.scheme() != "magnet" {
        return None;
    }
    let mut hash: Option<String> = None;
    let mut dn: Option<String> = None;
    for (k, v) in url.query_pairs() {
        if k == "xt" {
            if let Some(h) = v.strip_prefix("urn:btih:") {
                hash = Some(h.to_ascii_lowercase());
            }
        } else if k == "dn" && !v.trim().is_empty() {
            dn = Some(v.into_owned());
        }
    }
    hash.map(|h| (h, dn))
}

trait NntpStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> NntpStream for T {}

pub struct NntpConn {
    reader: BufReader<Box<dyn NntpStream>>,
}

#[allow(deprecated)] // Keep ring to avoid cmake build deps in Docker builds.
static TLS_CONFIG: Lazy<Arc<ClientConfig>> = Lazy::new(|| {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    Arc::new(
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .expect("ring TLS protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
});

impl NntpConn {
    pub async fn connect(
        host: &str,
        port: u16,
        use_tls: bool,
        username: Option<&str>,
        password: Option<&str>,
    ) -> Result<(Self, String), String> {
        let tcp = tokio::time::timeout(
            Duration::from_secs(10),
            TcpStream::connect((host, port)),
        )
        .await
        .map_err(|_| format!("Timed out connecting to {host}:{port}"))?
        .map_err(|e| format!("TCP connect error: {e}"))?;

        let stream: Box<dyn NntpStream> = if use_tls {
            let connector = TlsConnector::from(TLS_CONFIG.clone());
            let server_name = ServerName::try_from(host.to_string())
                .map_err(|_| format!("Invalid TLS server name: {host}"))?;
            let tls_stream = tokio::time::timeout(
                Duration::from_secs(10),
                connector.connect(server_name, tcp),
            )
            .await
            .map_err(|_| format!("TLS handshake timed out with {host}:{port}"))?
            .map_err(|e| format!("TLS error: {e}"))?;
            Box::new(tls_stream)
        } else {
            Box::new(tcp)
        };

        let mut conn = Self {
            reader: BufReader::new(stream),
        };
        let greeting = conn.read_line_timeout().await?;
        if !greeting.starts_with("200") && !greeting.starts_with("201") {
            return Err(format!("Unexpected NNTP greeting: {greeting}"));
        }

        if let Some(u) = username.filter(|s| !s.is_empty()) {
            let resp = conn.command(&format!("AUTHINFO USER {u}")).await?;
            if resp.starts_with("381") {
                let pass = password.unwrap_or("");
                let p_resp = conn.command(&format!("AUTHINFO PASS {pass}")).await?;
                if !p_resp.starts_with("281") {
                    return Err(format!("NNTP authentication failed: {p_resp}"));
                }
            } else if !resp.starts_with("281") {
                return Err(format!("NNTP AUTHINFO USER rejected: {resp}"));
            }
        }
        Ok((conn, greeting))
    }

    async fn read_line_timeout(&mut self) -> Result<String, String> {
        let mut line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(15), self.reader.read_line(&mut line))
            .await
            .map_err(|_| "NNTP read timeout".to_string())?
            .map_err(|e| format!("NNTP read error: {e}"))?;
        if n == 0 {
            return Err("NNTP connection closed".to_string());
        }
        Ok(line.trim_end_matches(['\r', '\n']).to_string())
    }

    async fn command(&mut self, cmd: &str) -> Result<String, String> {
        let mut bytes = cmd.as_bytes().to_vec();
        bytes.extend_from_slice(b"\r\n");
        tokio::time::timeout(
            Duration::from_secs(10),
            self.reader.get_mut().write_all(&bytes),
        )
        .await
        .map_err(|_| "NNTP write timeout".to_string())?
        .map_err(|e| format!("NNTP write error: {e}"))?;
        self.read_line_timeout().await
    }

    pub async fn stat_article(&mut self, msg_id: &str) -> Result<bool, String> {
        let id = if msg_id.starts_with('<') {
            msg_id.to_string()
        } else {
            format!("<{msg_id}>")
        };
        let resp = self.command(&format!("STAT {id}")).await?;
        Ok(resp.starts_with("223"))
    }

    pub async fn fetch_body_decoded(&mut self, msg_id: &str) -> Result<Option<Vec<u8>>, String> {
        let id = if msg_id.starts_with('<') {
            msg_id.to_string()
        } else {
            format!("<{msg_id}>")
        };
        let started = Instant::now();
        let resp = self.command(&format!("BODY {id}")).await?;
        if resp.starts_with("430") {
            USENET_METRICS.record(0, 1, 0, 1, started.elapsed().as_millis() as u64);
            return Ok(None);
        }
        if !resp.starts_with("222") {
            USENET_METRICS.record(0, 1, 1, 0, started.elapsed().as_millis() as u64);
            return Err(format!("NNTP BODY failed: {resp}"));
        }
        let mut raw = Vec::with_capacity(64 * 1024);
        loop {
            let mut line = Vec::new();
            let n = tokio::time::timeout(
                Duration::from_secs(20),
                self.reader.read_until(b'\n', &mut line),
            )
            .await
            .map_err(|_| "NNTP body read timeout".to_string())?
            .map_err(|e| format!("NNTP body read error: {e}"))?;
            if n == 0 {
                break;
            }
            if line == b".\r\n" || line == b".\n" {
                break;
            }
            raw.extend_from_slice(&line);
        }
        let decoded = yenc_decode(&raw).unwrap_or(raw);
        USENET_METRICS.record(
            decoded.len() as u64,
            1,
            0,
            0,
            started.elapsed().as_millis() as u64,
        );
        Ok(Some(decoded))
    }

    pub async fn quit(mut self) {
        let _ = self.command("QUIT").await;
    }
}

pub async fn test_nntp_provider(provider: &Value) -> Value {
    let host = provider.get("host").and_then(|v| v.as_str()).unwrap_or("");
    let port = provider.get("port").and_then(|v| v.as_u64()).unwrap_or(563) as u16;
    let tls = provider
        .get("tls")
        .or_else(|| provider.get("ssl"))
        .and_then(|v| v.as_bool())
        .unwrap_or(port == 563);
    let user = provider
        .get("username")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty());
    let pass = provider
        .get("password")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty() && *s != "__stored__");
    let pid = provider
        .get("id")
        .and_then(|v| v.as_str())
        .unwrap_or(host)
        .to_string();

    if host.is_empty() {
        return json!({ "ok": false, "error": "host is required" });
    }
    let started = Instant::now();
    match NntpConn::connect(host, port, tls, user, pass).await {
        Ok((conn, greeting)) => {
            let ms = started.elapsed().as_millis() as u64;
            conn.quit().await;
            USENET_METRICS
                .provider_last_ok_ms
                .insert(pid.clone(), Utc::now().timestamp_millis());
            USENET_METRICS.provider_errors.remove(&pid);
            json!({ "ok": true, "latencyMs": ms, "greeting": greeting })
        }
        Err(err) => {
            USENET_METRICS
                .provider_errors
                .insert(pid, err.clone());
            json!({ "ok": false, "error": err })
        }
    }
}

pub async fn speedtest_nntp_provider(provider: &Value) -> Value {
    let host = provider.get("host").and_then(|v| v.as_str()).unwrap_or("");
    let port = provider.get("port").and_then(|v| v.as_u64()).unwrap_or(563) as u16;
    let tls = provider
        .get("tls")
        .or_else(|| provider.get("ssl"))
        .and_then(|v| v.as_bool())
        .unwrap_or(port == 563);
    let user = provider
        .get("username")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty());
    let pass = provider
        .get("password")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty() && *s != "__stored__");
    if host.is_empty() {
        return json!({ "ok": false, "error": "host is required" });
    }
    let started = Instant::now();
    match NntpConn::connect(host, port, tls, user, pass).await {
        Ok((mut conn, greeting)) => {
            let connect_ms = started.elapsed().as_millis() as u64;
            let cmd_start = Instant::now();
            let _ = conn.command("CAPABILITIES").await;
            let _ = conn.command("DATE").await;
            let cmd_ms = cmd_start.elapsed().as_millis() as u64;
            conn.quit().await;
            json!({
                "ok": true,
                "latencyMs": connect_ms,
                "commandLatencyMs": cmd_ms,
                "greeting": greeting,
            })
        }
        Err(err) => json!({ "ok": false, "error": err }),
    }
}

pub async fn fetch_nzb_range(
    segments: &[NzbSegment],
    providers: &[Value],
    start: u64,
    end_inclusive: u64,
) -> Result<Vec<u8>, String> {
    if segments.is_empty() {
        return Err("No NZB segments available".to_string());
    }
    if start > end_inclusive {
        return Ok(Vec::new());
    }

    // Collect overlapping segments cleanly
    let mut offset = 0u64;
    let mut needed: Vec<(&NzbSegment, u64, u64)> = Vec::new();
    for seg in segments {
        let seg_start = offset;
        let seg_end = offset.saturating_add(seg.bytes);
        offset = seg_end;
        if seg.bytes == 0 || seg_end <= start || seg_start > end_inclusive {
            continue;
        }
        let local_start = start.saturating_sub(seg_start);
        let local_end = (end_inclusive + 1).min(seg_end).saturating_sub(seg_start);
        if local_start < local_end {
            needed.push((seg, local_start, local_end));
        }
    }
    if needed.is_empty() {
        return Ok(Vec::new());
    }

    let active_providers: Vec<&Value> = providers
        .iter()
        .filter(|p| p.get("enabled").and_then(|v| v.as_bool()) != Some(false))
        .filter(|p| !p.get("host").and_then(|v| v.as_str()).unwrap_or("").is_empty())
        .collect();
    if active_providers.is_empty() {
        return Err("No enabled NNTP providers configured".to_string());
    }

    let mut last_err = String::from("NNTP fetch failed");
    for prov in active_providers {
        let host = prov.get("host").and_then(|v| v.as_str()).unwrap_or("");
        let port = prov.get("port").and_then(|v| v.as_u64()).unwrap_or(563) as u16;
        let tls = prov
            .get("tls")
            .or_else(|| prov.get("ssl"))
            .and_then(|v| v.as_bool())
            .unwrap_or(port == 563);
        let user = prov.get("username").and_then(|v| v.as_str()).filter(|s| !s.is_empty());
        let pass = prov
            .get("password")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty() && *s != "__stored__");

        match NntpConn::connect(host, port, tls, user, pass).await {
            Ok((mut conn, _)) => {
                let mut assembled = Vec::with_capacity((end_inclusive - start + 1) as usize);
                let mut ok = true;
                for (seg, lstart, lend) in &needed {
                    match conn.fetch_body_decoded(&seg.message_id).await {
                        Ok(Some(bytes)) => {
                            let s = (*lstart as usize).min(bytes.len());
                            let e = (*lend as usize).min(bytes.len());
                            assembled.extend_from_slice(&bytes[s..e]);
                        }
                        Ok(None) => {
                            last_err = format!("Missing article {}", seg.message_id);
                            ok = false;
                            break;
                        }
                        Err(e) => {
                            last_err = e;
                            ok = false;
                            break;
                        }
                    }
                }
                conn.quit().await;
                if ok {
                    return Ok(assembled);
                }
            }
            Err(e) => last_err = e,
        }
    }

    Err(last_err)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TorrentStreamMeta {
    pub info_hash: String,
    pub piece_length: u64,
    pub file_offset: u64,
    pub file_size: u64,
    #[serde(default)]
    pub trackers: Vec<String>,
    #[serde(default)]
    pub pieces_hex: String,
}

fn percent_encode_bytes(raw: &[u8]) -> String {
    let mut out = String::with_capacity(raw.len() * 3);
    for &b in raw {
        out.push('%');
        out.push_str(&format!("{b:02X}"));
    }
    out
}

async fn scrape_http_peers(
    http: &reqwest::Client,
    tracker: &str,
    info_hash_bytes: &[u8; 20],
    left: u64,
) -> Vec<(String, u16)> {
    if !tracker.starts_with("http://") && !tracker.starts_with("https://") {
        return Vec::new();
    }
    let sep = if tracker.contains('?') { '&' } else { '?' };
    let enc_hash = percent_encode_bytes(info_hash_bytes);
    let peer_id = b"-AR2393-000000000001";
    let url = format!(
        "{tracker}{sep}info_hash={enc_hash}&peer_id={}&port=6881&uploaded=0&downloaded=0&left={left}&compact=1&numwant=15",
        percent_encode_bytes(peer_id)
    );
    let Ok(resp) = http.get(&url).timeout(Duration::from_secs(6)).send().await else {
        return Vec::new();
    };
    let Ok(body) = resp.bytes().await else {
        return Vec::new();
    };
    let mut pos = 0usize;
    let Some((Bencode::Dict(dict), _, _)) = parse_bencode(&body, &mut pos) else {
        return Vec::new();
    };
    let mut peers = Vec::new();
    match dict_get(&dict, b"peers") {
        Some(Bencode::Bytes(compact)) => {
            for chunk in compact.as_chunks::<6>().0 {
                let ip = format!("{}.{}.{}.{}", chunk[0], chunk[1], chunk[2], chunk[3]);
                let port = u16::from_be_bytes([chunk[4], chunk[5]]);
                if port > 0 {
                    peers.push((ip, port));
                }
            }
        }
        Some(Bencode::List(list)) => {
            for entry in list {
                if let Bencode::Dict(pd) = entry {
                    if let (Some(Bencode::Bytes(ip_b)), Some(Bencode::Int(pt))) =
                        (dict_get(pd, b"ip"), dict_get(pd, b"port"))
                    {
                        if *pt > 0 && *pt <= 65535 {
                            peers.push((String::from_utf8_lossy(ip_b).into_owned(), *pt as u16));
                        }
                    }
                }
            }
        }
        _ => {}
    }
    peers
}

async fn download_piece_from_peer(
    host: &str,
    port: u16,
    info_hash: &[u8; 20],
    piece_index: u32,
    piece_len: u32,
) -> Result<Vec<u8>, String> {
    use tokio::io::AsyncReadExt;
    let mut sock = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect((host, port)))
        .await
        .map_err(|_| "Peer connect timeout".to_string())?
        .map_err(|e| format!("Peer connect error: {e}"))?;

    let mut handshake = [0u8; 68];
    handshake[0] = 19;
    handshake[1..20].copy_from_slice(b"BitTorrent protocol");
    handshake[28..48].copy_from_slice(info_hash);
    handshake[48..68].copy_from_slice(b"-AR2393-000000000001");
    sock.write_all(&handshake)
        .await
        .map_err(|e| format!("Handshake write failed: {e}"))?;

    let mut peer_hs = [0u8; 68];
    tokio::time::timeout(Duration::from_secs(5), sock.read_exact(&mut peer_hs))
        .await
        .map_err(|_| "Handshake read timeout".to_string())?
        .map_err(|e| format!("Handshake read failed: {e}"))?;
    if &peer_hs[28..48] != info_hash {
        return Err("Peer info_hash mismatch".to_string());
    }

    // Send Interested (len=1, id=2)
    sock.write_all(&[0, 0, 0, 1, 2])
        .await
        .map_err(|e| format!("Interested write failed: {e}"))?;

    let mut unchoked = false;
    let mut out = vec![0u8; piece_len as usize];
    let mut received = vec![false; (piece_len as usize).div_ceil(16_384)];
    let mut requested = false;

    for _ in 0..512 {
        if received.iter().all(|&r| r) {
            return Ok(out);
        }
        let mut len_buf = [0u8; 4];
        if tokio::time::timeout(Duration::from_secs(8), sock.read_exact(&mut len_buf))
            .await
            .map_err(|_| "Peer frame timeout".to_string())?
            .map_err(|e| format!("Peer frame error: {e}"))
            .is_err()
        {
            break;
        }
        let msg_len = u32::from_be_bytes(len_buf) as usize;
        if msg_len == 0 {
            continue;
        }
        if msg_len > 256 * 1024 {
            return Err("Peer message too large".to_string());
        }
        let mut msg = vec![0u8; msg_len];
        tokio::time::timeout(Duration::from_secs(8), sock.read_exact(&mut msg))
            .await
            .map_err(|_| "Peer payload timeout".to_string())?
            .map_err(|e| format!("Peer payload error: {e}"))?;

        match msg[0] {
            1 => {
                unchoked = true;
            }
            0 => unchoked = false,
            7 if msg.len() >= 9 => {
                let p_idx = u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]);
                let begin = u32::from_be_bytes([msg[5], msg[6], msg[7], msg[8]]) as usize;
                let data = &msg[9..];
                if p_idx == piece_index && begin + data.len() <= out.len() {
                    out[begin..begin + data.len()].copy_from_slice(data);
                    let blk = begin / 16_384;
                    if blk < received.len() {
                        received[blk] = true;
                    }
                }
            }
            _ => {}
        }

        if unchoked && !requested {
            requested = true;
            let mut offset = 0u32;
            while offset < piece_len {
                let blk_len = (piece_len - offset).min(16_384);
                let mut req = [0u8; 17];
                req[0..4].copy_from_slice(&13u32.to_be_bytes());
                req[4] = 6;
                req[5..9].copy_from_slice(&piece_index.to_be_bytes());
                req[9..13].copy_from_slice(&offset.to_be_bytes());
                req[13..17].copy_from_slice(&blk_len.to_be_bytes());
                sock.write_all(&req)
                    .await
                    .map_err(|e| format!("Request block error: {e}"))?;
                offset += blk_len;
            }
        }
    }

    if received.iter().all(|&r| r) {
        Ok(out)
    } else {
        Err("Incomplete piece from peer".to_string())
    }
}

pub async fn fetch_torrent_range(
    http: &reqwest::Client,
    meta: &TorrentStreamMeta,
    start: u64,
    end_inclusive: u64,
) -> Result<Vec<u8>, String> {
    if meta.piece_length == 0 || meta.trackers.is_empty() {
        return Err("Torrent lacks piece_length or HTTP tracker metadata".to_string());
    }
    let hash_bytes_vec = hex::decode(&meta.info_hash).map_err(|_| "Invalid info_hash hex".to_string())?;
    if hash_bytes_vec.len() != 20 {
        return Err("Invalid 20-byte info_hash".to_string());
    }
    let mut info_hash = [0u8; 20];
    info_hash.copy_from_slice(&hash_bytes_vec);

    let mut peers = Vec::new();
    for tr in meta.trackers.iter().take(5) {
        let mut found = scrape_http_peers(http, tr, &info_hash, meta.file_size).await;
        peers.append(&mut found);
        if !peers.is_empty() {
            break;
        }
    }
    if peers.is_empty() {
        return Err("No BitTorrent peers available from trackers".to_string());
    }

    let abs_start = meta.file_offset.saturating_add(start);
    let abs_end = meta.file_offset.saturating_add(end_inclusive);
    let first_piece = (abs_start / meta.piece_length) as u32;
    let last_piece = (abs_end / meta.piece_length) as u32;
    let mut assembled = Vec::with_capacity((end_inclusive - start + 1) as usize);

    for pidx in first_piece..=last_piece {
        let p_start = (pidx as u64) * meta.piece_length;
        let p_len = meta.piece_length as u32;
        let mut piece_data: Option<Vec<u8>> = None;
        for (ip, port) in peers.iter().take(4) {
            if let Ok(buf) = download_piece_from_peer(ip, *port, &info_hash, pidx, p_len).await {
                let hex_off = (pidx as usize) * 40;
                if meta.pieces_hex.len() >= hex_off + 40 {
                    let expected = &meta.pieces_hex[hex_off..hex_off + 40];
                    if hex::encode(sha1_digest(&buf)) != expected {
                        continue;
                    }
                }
                piece_data = Some(buf);
                break;
            }
        }
        let Some(pbuf) = piece_data else {
            return Err(format!("Failed to download piece {pidx} from peers"));
        };
        let slice_start = abs_start.saturating_sub(p_start) as usize;
        let slice_end = (abs_end + 1)
            .min(p_start + meta.piece_length)
            .saturating_sub(p_start) as usize;
        if slice_start < slice_end && slice_end <= pbuf.len() {
            assembled.extend_from_slice(&pbuf[slice_start..slice_end]);
        }
    }

    Ok(assembled)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nzb_and_yenc_article() {
        let xml = r#"<?xml version="1.0" encoding="utf-8" ?>
        <nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
          <file poster="a@b.com" date="1700000000" subject='Sample.Release "Sample.Release.mkv" yEnc (1/2)'>
            <groups><group>alt.binaries.test</group></groups>
            <segments>
              <segment bytes="1024" number="2">seg2@example</segment>
              <segment bytes="1024" number="1">seg1@example</segment>
            </segments>
          </file>
        </nzb>"#;
        let parsed = parse_nzb_xml(xml).expect("parse nzb");
        assert_eq!(parsed.files.len(), 1);
        assert_eq!(parsed.files[0].name, "Sample.Release.mkv");
        assert_eq!(parsed.files[0].segments[0].number, 1);
        assert_eq!(parsed.total_bytes, 2048);

        // Encode "Hello" in yEnc: byte + 42
        let encoded: Vec<u8> = b"Hello".iter().map(|b| b.wrapping_add(42)).collect();
        let mut frame = b"=ybegin line=128 size=5 name=a.bin\r\n".to_vec();
        frame.extend_from_slice(&encoded);
        frame.extend_from_slice(b"\r\n=yend size=5\r\n");
        let decoded = yenc_decode(&frame).expect("yenc decode");
        assert_eq!(decoded, b"Hello");
    }

    #[test]
    fn parses_magnet_and_torrent() {
        let mag = "magnet:?xt=urn:btih:0123456789ABCDEF0123456789ABCDEF01234567&dn=Sample%20Movie";
        let (h, dn) = parse_magnet_uri(mag).expect("magnet");
        assert_eq!(h, "0123456789abcdef0123456789abcdef01234567");
        assert_eq!(dn.as_deref(), Some("Sample Movie"));
        let mag_tr = "magnet:?xt=urn:btih:0123456789ABCDEF0123456789ABCDEF01234567&tr=https://tracker.example/announce";
        assert_eq!(
            parse_magnet_trackers(mag_tr),
            vec!["https://tracker.example/announce".to_string()]
        );
    }
}
