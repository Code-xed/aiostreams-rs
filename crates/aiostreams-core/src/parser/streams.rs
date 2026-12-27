use once_cell::sync::Lazy;
use regex::Regex;
use uuid::Uuid;

use crate::constants::{flag_to_language, service_metadata, SERVICES};
use crate::models::{
    Addon, ParsedFile, ParsedStream, Stream, StreamErrorInfo, StreamServiceInfo, TorrentInfo,
};
use crate::parser::file::FileParser;

static SIZE_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?i)(\d+(?:\.\d+)?)\s*(KB|KiB|MB|MiB|GB|GiB|TB|TiB)").unwrap());
static SEEDERS_RE: Lazy<Regex> = Lazy::new(|| Regex::new(r"[👥👤🌱]\s*(\d+)").unwrap());
static INDEXER_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?:🌐|⚙️|🔗|🔎|🔍|📡)\s*([^\n|•]+)").unwrap());
static AGE_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?:📅\s*)?(\d+(?:\.\d+)?)\s*(h|hr|hrs|d|day|days|w|wk|mo|y|yr)\b").unwrap());
static MAGNET_HASH_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"(?i)btih:([a-f0-9]{40}|[a-z2-7]{32})").unwrap());
static FILENAME_LINE_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)([^\n/\\]+\.(?:mkv|mp4|avi|mov|wmv|flv|webm|m4v|ts|m2ts|iso))").unwrap()
});
static INVALID_CRED_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"(?i)(?:invalid\s+\w+\s+(?:account|apikey|token)|public\s+rate[-\s]?limit\s+exceeded)")
        .unwrap()
});

pub struct StreamParser {
    addon: Addon,
}

impl StreamParser {
    pub fn new(addon: Addon) -> Self {
        Self { addon }
    }

    pub fn parse(&self, mut stream: Stream) -> Option<ParsedStream> {
        let description = stream.description.clone().or_else(|| stream.title.clone());
        let name = stream.name.clone();

        if let Some(ref url) = stream.url {
            if url.starts_with("magnet:") {
                if let Some(hash) = extract_info_hash_from_magnet(url) {
                    stream.info_hash = Some(hash);
                }
                stream.url = None;
            }
        }

        // Fast-path when upstream already returned AIOStreams `streamData`.
        if let Some(sd) = stream.stream_data.clone() {
            let stream_type = sd.stream_type.unwrap_or_else(|| infer_type(&stream, sd.service.as_ref()));
            return Some(ParsedStream {
                id: sd.id.unwrap_or_else(|| Uuid::new_v4().to_string()),
                proxied: sd.proxied,
                addon: self.addon.clone(),
                parsed_file: sd.parsed_file,
                message: sd.message,
                regex_matched: sd.regex_matched,
                ranked_regexes_matched: sd.ranked_regexes_matched,
                regex_score: sd.regex_score,
                keyword_matched: sd.keyword_matched,
                stream_expression_matched: sd.stream_expression_matched,
                ranked_stream_expressions_matched: sd.ranked_stream_expressions_matched,
                stream_expression_score: sd.stream_expression_score,
                size: sd.size,
                folder_size: sd.folder_size,
                stream_type,
                indexer: sd.indexer,
                age: sd.age,
                torrent: sd.torrent,
                country_whitelist: stream
                    .behavior_hints
                    .as_ref()
                    .and_then(|b| b.country_whitelist.clone()),
                not_web_ready: stream
                    .behavior_hints
                    .as_ref()
                    .and_then(|b| b.not_web_ready),
                binge_group: stream
                    .behavior_hints
                    .as_ref()
                    .and_then(|b| b.binge_group.clone()),
                request_headers: stream
                    .behavior_hints
                    .as_ref()
                    .and_then(|b| b.proxy_headers.as_ref())
                    .and_then(|p| p.request.clone()),
                response_headers: stream
                    .behavior_hints
                    .as_ref()
                    .and_then(|b| b.proxy_headers.as_ref())
                    .and_then(|p| p.response.clone()),
                video_hash: stream
                    .behavior_hints
                    .as_ref()
                    .and_then(|b| b.video_hash.clone()),
                subtitles: stream.subtitles,
                filename: sd.filename,
                folder_name: sd.folder_name,
                service: sd.service,
                duration: sd.duration,
                bitrate: sd.bitrate,
                library: sd.library,
                id_matched: stream.id_matched,
                seadex: sd.seadex,
                passthrough: None,
                url: stream.url,
                nzb_url: sd.nzb_url.or(stream.nzb_url),
                info_url: stream.info_url,
                release_key: sd.release_key.or(stream.release_key),
                failover_variants: None,
                servers: stream.servers,
                rar_urls: stream.rar_urls,
                zip_urls: stream.zip_urls,
                seven_zip_urls: stream.seven_zip_urls,
                tgz_urls: stream.tgz_urls,
                tar_urls: stream.tar_urls,
                yt_id: stream.yt_id,
                external_url: stream.external_url,
                preloading: None,
                error: sd.error,
                original_name: name,
                original_description: description,
                extra: None,
                other_behavior_hints: stream.behavior_hints,
            });
        }

        let combined = format!(
            "{}\n{}",
            name.as_deref().unwrap_or(""),
            description.as_deref().unwrap_or("")
        );

        if INVALID_CRED_RE.is_match(&combined) {
            return Some(ParsedStream {
                id: Uuid::new_v4().to_string(),
                proxied: None,
                addon: self.addon.clone(),
                parsed_file: None,
                message: None,
                regex_matched: None,
                ranked_regexes_matched: None,
                regex_score: None,
                keyword_matched: None,
                stream_expression_matched: None,
                ranked_stream_expressions_matched: None,
                stream_expression_score: None,
                size: None,
                folder_size: None,
                stream_type: "error".to_string(),
                indexer: None,
                age: None,
                torrent: None,
                country_whitelist: None,
                not_web_ready: None,
                binge_group: None,
                request_headers: None,
                response_headers: None,
                video_hash: None,
                subtitles: None,
                filename: None,
                folder_name: None,
                service: None,
                duration: None,
                bitrate: None,
                library: None,
                id_matched: None,
                seadex: None,
                passthrough: None,
                url: None,
                nzb_url: None,
                info_url: None,
                release_key: None,
                failover_variants: None,
                servers: None,
                rar_urls: None,
                zip_urls: None,
                seven_zip_urls: None,
                tgz_urls: None,
                tar_urls: None,
                yt_id: None,
                external_url: None,
                preloading: None,
                error: Some(StreamErrorInfo {
                    title: self.addon.name.clone(),
                    description: description.clone().unwrap_or_else(|| combined.clone()),
                }),
                original_name: name,
                original_description: description,
                extra: None,
                other_behavior_hints: None,
            });
        }

        let filename = stream
            .behavior_hints
            .as_ref()
            .and_then(|b| b.filename.clone())
            .or_else(|| {
                FILENAME_LINE_RE
                    .captures(&combined)
                    .and_then(|c| c.get(1))
                    .map(|m| m.as_str().trim().to_string())
            })
            .or_else(|| {
                description
                    .as_deref()
                    .and_then(|d| d.lines().next())
                    .map(|l| l.trim().to_string())
                    .filter(|l| !l.is_empty())
            });

        let mut parsed_file: Option<ParsedFile> = filename.as_deref().map(FileParser::parse);

        // Enrich languages from flag emojis present in description/name.
        if let Some(ref mut pf) = parsed_file {
            for flag in [
                "🇺🇸", "🇬🇧", "🇯🇵", "🇨🇳", "🇷🇺", "🇵🇹", "🇧🇷", "🇪🇸", "🇲🇽", "🇫🇷", "🇩🇪", "🇮🇹",
                "🇰🇷", "🇮🇳", "🇹🇭", "🇻🇳", "🇮🇩", "🇹🇷", "🇮🇱", "🇺🇦", "🇬🇷", "🇵🇱", "🇨🇿", "🇭🇺",
                "🇷🇴", "🇳🇱", "🇩🇰", "🇫🇮", "🇸🇪", "🇳🇴", "🌐",
            ] {
                if combined.contains(flag) {
                    if let Some(lang) = flag_to_language(flag) {
                        if !pf.languages.iter().any(|l| l == lang) {
                            pf.languages.push(lang.to_string());
                        }
                    }
                }
            }
        }

        let size = stream
            .behavior_hints
            .as_ref()
            .and_then(|b| b.video_size)
            .or_else(|| parse_size_bytes(&combined));

        let seeders = SEEDERS_RE
            .captures(&combined)
            .and_then(|c| c.get(1))
            .and_then(|m| m.as_str().parse::<u32>().ok());

        let indexer = INDEXER_RE
            .captures(&combined)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().trim().to_string());

        let age = parse_age_hours(&combined);
        let service = detect_service(&combined);
        let stream_type = infer_type(&stream, service.as_ref());

        let torrent = if stream.info_hash.is_some() || seeders.is_some() || stream.sources.is_some() {
            Some(TorrentInfo {
                info_hash: stream.info_hash.clone().map(|h| h.to_lowercase()),
                file_idx: stream.file_idx,
                seeders,
                sources: stream.sources.clone(),
                private: None,
                freeleech: None,
                file: filename.clone(),
                title: parsed_file.as_ref().and_then(|p| p.title.clone()),
            })
        } else {
            None
        };

        let proxied = stream
            .url
            .as_deref()
            .map(|u| u.contains("/api/v1/proxy/") || u.contains("/proxy/stream"))
            .filter(|&b| b);

        let library = Some(combined.contains("☁️") || combined.contains("Your Media"))
            .filter(|&b| b);

        Some(ParsedStream {
            id: Uuid::new_v4().to_string(),
            proxied,
            addon: self.addon.clone(),
            parsed_file,
            message: None,
            regex_matched: None,
            ranked_regexes_matched: None,
            regex_score: None,
            keyword_matched: None,
            stream_expression_matched: None,
            ranked_stream_expressions_matched: None,
            stream_expression_score: None,
            size,
            folder_size: None,
            stream_type,
            indexer,
            age,
            torrent,
            country_whitelist: stream
                .behavior_hints
                .as_ref()
                .and_then(|b| b.country_whitelist.clone()),
            not_web_ready: stream
                .behavior_hints
                .as_ref()
                .and_then(|b| b.not_web_ready),
            binge_group: stream
                .behavior_hints
                .as_ref()
                .and_then(|b| b.binge_group.clone()),
            request_headers: stream
                .behavior_hints
                .as_ref()
                .and_then(|b| b.proxy_headers.as_ref())
                .and_then(|p| p.request.clone()),
            response_headers: stream
                .behavior_hints
                .as_ref()
                .and_then(|b| b.proxy_headers.as_ref())
                .and_then(|p| p.response.clone()),
            video_hash: stream
                .behavior_hints
                .as_ref()
                .and_then(|b| b.video_hash.clone()),
            subtitles: stream.subtitles,
            filename,
            folder_name: None,
            service,
            duration: None,
            bitrate: None,
            library,
            id_matched: stream.id_matched,
            seadex: None,
            passthrough: None,
            url: stream.url,
            nzb_url: stream.nzb_url,
            info_url: stream.info_url,
            release_key: stream.release_key,
            failover_variants: None,
            servers: stream.servers,
            rar_urls: stream.rar_urls,
            zip_urls: stream.zip_urls,
            seven_zip_urls: stream.seven_zip_urls,
            tgz_urls: stream.tgz_urls,
            tar_urls: stream.tar_urls,
            yt_id: stream.yt_id,
            external_url: stream.external_url,
            preloading: None,
            error: None,
            original_name: name,
            original_description: description,
            extra: None,
            other_behavior_hints: stream.behavior_hints,
        })
    }
}

pub fn extract_info_hash_from_magnet(magnet: &str) -> Option<String> {
    MAGNET_HASH_RE
        .captures(magnet)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_lowercase())
}

pub fn parse_size_bytes(text: &str) -> Option<u64> {
    let caps = SIZE_RE.captures(text)?;
    let num: f64 = caps.get(1)?.as_str().parse().ok()?;
    let unit = caps.get(2)?.as_str().to_uppercase();
    let mult = match unit.as_str() {
        "KB" | "KIB" => 1024.0,
        "MB" | "MIB" => 1024.0 * 1024.0,
        "GB" | "GIB" => 1024.0 * 1024.0 * 1024.0,
        "TB" | "TIB" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => 1.0,
    };
    Some((num * mult) as u64)
}

pub fn parse_age_hours(text: &str) -> Option<f64> {
    let caps = AGE_RE.captures(text)?;
    let val: f64 = caps.get(1)?.as_str().parse().ok()?;
    let unit = caps.get(2)?.as_str().to_lowercase();
    let mult = match unit.as_str() {
        "h" | "hr" | "hrs" => 1.0,
        "d" | "day" | "days" => 24.0,
        "w" | "wk" => 24.0 * 7.0,
        "mo" => 24.0 * 30.0,
        "y" | "yr" => 24.0 * 365.0,
        _ => 1.0,
    };
    Some(val * mult)
}

fn detect_service(text: &str) -> Option<StreamServiceInfo> {
    let cached = text.contains('⚡')
        || text.contains("[RD+]")
        || text.contains("[TB+]")
        || text.contains("[AD+]")
        || text.contains("[PM+]")
        || text.contains("[DL+]")
        || text.contains("Instant");

    let uncached = text.contains('⏳')
        || text.contains("download]")
        || text.contains("❌ Not Ready");

    for svc_id in SERVICES {
        if let Some(meta) = service_metadata(svc_id) {
            for kn in meta.known_names {
                let bracketed = format!("[{kn}");
                let paren = format!("({kn})");
                if text.contains(&bracketed) || text.contains(&paren) {
                    return Some(StreamServiceInfo {
                        id: meta.id.to_string(),
                        cached: cached || !uncached,
                    });
                }
            }
        }
    }
    None
}

fn infer_type(stream: &Stream, service: Option<&StreamServiceInfo>) -> String {
    if stream.yt_id.is_some() {
        return "youtube".to_string();
    }
    if stream.external_url.is_some() && stream.url.is_none() {
        return "external".to_string();
    }
    if stream.nzb_url.is_some() || stream.servers.is_some() {
        return "stremio-usenet".to_string();
    }
    if stream.rar_urls.is_some()
        || stream.zip_urls.is_some()
        || stream.seven_zip_urls.is_some()
        || stream.tgz_urls.is_some()
        || stream.tar_urls.is_some()
    {
        return "archive".to_string();
    }
    if stream.info_hash.is_some() && stream.url.is_none() {
        return "p2p".to_string();
    }
    if let Some(svc) = service {
        if matches!(
            svc.id.as_str(),
            "easynews" | "nzbdav" | "altmount" | "nntp" | "stremthru_newz" | "aiostreams"
        ) {
            return "usenet".to_string();
        }
        return "debrid".to_string();
    }
    "http".to_string()
}
