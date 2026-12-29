use quick_xml::events::Event;
use quick_xml::Reader;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use urlencoding::{decode, encode};

use crate::config::GLOBAL_CONFIG;
use crate::crypto::{
    decrypt_string, encrypt_string, from_url_safe_base64, is_encrypted, to_url_safe_base64,
    IdParser, IdType, ParsedId,
};
use crate::debrid::{
    generate_playback_url, get_debrid_service, store_auth_from_service_config,
    token_from_store_auth, DebridMagnetCheckResult, FileInfo, PlaybackUrlRequest, StoreAuth,
};
use crate::error::{ApiError, ErrorCode};
use crate::metadata::{build_search_queries, MetadataService};
use crate::models::{
    Manifest, ManifestBehaviorHints, ManifestResource, ProxyHeaders, Stream, StreamBehaviorHints,
    StrictManifestResource, UserData,
};
use crate::seadex::SeaDexDataset;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuiltinAddonConfig {
    #[serde(default)]
    pub services: Vec<StoreAuth>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tmdb_api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tmdb_access_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tvdb_api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paginate: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub show_uncached: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_types: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub include_audio_files: Option<bool>,
}

impl BuiltinAddonConfig {
    pub fn from_user_and_options(
        user_data: &UserData,
        options: &HashMap<String, serde_json::Value>,
    ) -> Self {
        let services = user_data
            .services
            .as_ref()
            .map(|list| {
                list.iter()
                    .filter_map(store_auth_from_service_config)
                    .collect()
            })
            .unwrap_or_default();

        let str_opt = |key: &str| {
            options
                .get(key)
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        };

        let media_types = options
            .get("mediaTypes")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect()
            });

        Self {
            services,
            tmdb_api_key: user_data.tmdb_api_key.clone(),
            tmdb_access_token: user_data.tmdb_access_token.clone(),
            tvdb_api_key: user_data.tvdb_api_key.clone(),
            url: str_opt("url").or_else(|| str_opt("torznabUrl")).or_else(|| str_opt("newznabUrl")),
            api_key: str_opt("apiKey"),
            username: str_opt("username"),
            password: str_opt("password"),
            paginate: options.get("paginate").and_then(|v| v.as_bool()),
            show_uncached: options.get("showUncached").and_then(|v| v.as_bool()),
            media_types,
            refresh_token: str_opt("refreshToken"),
            access_token: str_opt("accessToken"),
            include_audio_files: options.get("includeAudioFiles").and_then(|v| v.as_bool()),
        }
    }
}

pub fn encode_builtin_config(cfg: &BuiltinAddonConfig) -> Result<String, ApiError> {
    let json = serde_json::to_string(cfg)
        .map_err(|e| ApiError::with_message(ErrorCode::InternalServerError, e.to_string()))?;
    encrypt_string(&json, Some(&GLOBAL_CONFIG.secret_key))
}

pub fn decode_builtin_config(encoded: &str) -> BuiltinAddonConfig {
    let decoded = decode(encoded)
        .map(|s| s.into_owned())
        .unwrap_or_else(|_| encoded.to_string());
    let json = if is_encrypted(&decoded) {
        decrypt_string(&decoded, Some(&GLOBAL_CONFIG.secret_key)).ok()
    } else {
        from_url_safe_base64(&decoded)
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
    };
    json.and_then(|s| serde_json::from_str::<BuiltinAddonConfig>(&s).ok())
        .unwrap_or_default()
}

pub fn encode_builtin_config_plain(cfg: &BuiltinAddonConfig) -> String {
    let json = serde_json::to_vec(cfg).unwrap_or_default();
    to_url_safe_base64(&json)
}

#[derive(Debug, Clone, Default)]
pub struct ScrapedItem {
    pub title: String,
    pub info_hash: Option<String>,
    pub magnet: Option<String>,
    pub nzb_url: Option<String>,
    pub direct_url: Option<String>,
    pub seeders: Option<u32>,
    pub size: Option<u64>,
    pub indexer: String,
    pub age_hours: Option<f64>,
    pub file_idx: Option<u32>,
    pub seadex_best: Option<bool>,
    pub sources: Vec<String>,
    pub proxy_headers: Option<ProxyHeaders>,
}

pub fn normalize_builtin_slug(slug: &str) -> &str {
    match slug {
        "easynews-search" | "easynews" => "easynews",
        "the-pirate-bay" | "tpb" => "the-pirate-bay",
        "torrent-galaxy" | "torrentgalaxy" => "torrent-galaxy",
        other => other,
    }
}

pub fn build_builtin_manifest(slug: &str, cfg: &BuiltinAddonConfig) -> Manifest {
    let norm = normalize_builtin_slug(slug);
    let types = cfg
        .media_types
        .clone()
        .unwrap_or_else(|| vec!["movie".to_string(), "series".to_string(), "anime".to_string()]);
    let id_prefixes = match norm {
        "seadex" => vec![
            "kitsu".to_string(),
            "mal".to_string(),
            "anilist".to_string(),
            "anidb".to_string(),
            "tt".to_string(),
        ],
        _ => vec![
            "tt".to_string(),
            "tmdb".to_string(),
            "tvdb".to_string(),
            "kitsu".to_string(),
            "mal".to_string(),
            "anilist".to_string(),
        ],
    };

    Manifest {
        id: format!("com.aiostreams.builtin.{norm}"),
        name: format!("AIOStreams Built-in ({norm})"),
        description: Some(format!("Native Rust built-in {norm} provider")),
        version: env!("CARGO_PKG_VERSION").to_string(),
        resources: vec![ManifestResource::Detailed(StrictManifestResource {
            name: "stream".to_string(),
            types: types.clone(),
            id_prefixes: Some(id_prefixes),
        })],
        types,
        id_prefixes: None,
        catalogs: Vec::new(),
        addon_catalogs: None,
        behavior_hints: Some(ManifestBehaviorHints {
            configurable: Some(false),
            ..Default::default()
        }),
        logo: None,
        background: None,
        contact_email: None,
    }
}

pub async fn fetch_builtin_streams(
    http: &reqwest::Client,
    slug: &str,
    cfg: &BuiltinAddonConfig,
    media_type: &str,
    raw_id: &str,
) -> Result<Vec<Stream>, ApiError> {
    let norm = normalize_builtin_slug(slug);
    let parsed_id = IdParser::parse(raw_id, media_type);
    let meta_svc = MetadataService::new(
        http.clone(),
        cfg.tmdb_api_key
            .clone()
            .or_else(|| GLOBAL_CONFIG.tmdb_api_key.clone()),
        cfg.tmdb_access_token
            .clone()
            .or_else(|| GLOBAL_CONFIG.tmdb_access_token.clone()),
    );
    let metadata = meta_svc.get_metadata(raw_id, media_type).await;
    let queries = build_search_queries(&metadata, parsed_id.as_ref(), media_type);

    let items = match norm {
        "knaben" => search_knaben(http, &queries, media_type).await,
        "eztv" => search_eztv(http, parsed_id.as_ref(), &queries).await,
        "the-pirate-bay" => search_the_pirate_bay(http, &queries, media_type).await,
        "torrent-galaxy" => search_torrent_galaxy(http, &queries).await,
        "therarbg" => search_therarbg(http, &queries).await,
        "torbox-search" => search_torbox_builtin(http, cfg, parsed_id.as_ref(), &queries).await,
        "tsukihime" => search_tsukihime(http, &queries).await,
        "xtream" => search_xtream(http, cfg, &queries).await,
        "m3u" | "livetv" => search_m3u(http, cfg, &queries).await,
        "prowlarr" => search_prowlarr(http, cfg, &queries, parsed_id.as_ref(), media_type).await,
        "torznab" => search_torznab(http, cfg, &queries, parsed_id.as_ref(), media_type).await,
        "newznab" => search_newznab(http, cfg, &queries, parsed_id.as_ref(), media_type).await,
        "seadex" => search_seadex(http, &meta_svc, parsed_id.as_ref()).await,
        "easynews" => search_easynews(http, cfg, &queries).await,
        "library" => search_library(http, cfg, metadata.title.as_deref().unwrap_or("")).await,
        "gdrive" => search_gdrive(http, cfg, &queries).await,
        _ => Vec::new(),
    };

    if items.is_empty() {
        return Ok(Vec::new());
    }

    build_streams_from_items(http, norm, cfg, raw_id, items).await
}

async fn build_streams_from_items(
    http: &reqwest::Client,
    addon_name: &str,
    cfg: &BuiltinAddonConfig,
    raw_id: &str,
    items: Vec<ScrapedItem>,
) -> Result<Vec<Stream>, ApiError> {
    let hashes: Vec<String> = items
        .iter()
        .filter_map(|i| i.info_hash.as_ref().map(|h| h.to_lowercase()))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();

    let mut checks_by_service: HashMap<String, HashMap<String, DebridMagnetCheckResult>> =
        HashMap::new();
    let stremthru = GLOBAL_CONFIG.stremthru_url.clone();

    for auth in &cfg.services {
        if let Some(token) = token_from_store_auth(auth) {
            if let Some(svc) =
                get_debrid_service(&auth.id, token, http.clone(), stremthru.clone())
            {
                if svc.supports_torrents() && !hashes.is_empty() {
                    if let Ok(res) = svc.check_magnets(&hashes).await {
                        checks_by_service.insert(auth.id.clone(), res);
                    }
                }
            }
        }
    }

    let mut streams = Vec::new();
    let show_uncached = cfg.show_uncached.unwrap_or(true);

    for item in items {
        // Direct HTTP stream (e.g. Easynews / Library direct URL)
        if let Some(ref direct_url) = item.direct_url {
            let size_label = format_size(item.size);
            streams.push(Stream {
                name: Some(format!("[{}] {addon_name}", item.indexer)),
                description: Some(format!("{} | {size_label}", item.title)),
                url: Some(direct_url.clone()),
                file_idx: item.file_idx,
                behavior_hints: Some(StreamBehaviorHints {
                    filename: Some(item.title.clone()),
                    video_size: item.size,
                    proxy_headers: item.proxy_headers.clone(),
                    not_web_ready: item.proxy_headers.as_ref().map(|_| true),
                    ..Default::default()
                }),
                ..Default::default()
            });
            continue;
        }

        // Usenet NZB item
        if let Some(ref nzb_url) = item.nzb_url {
            let mut matched_usenet = false;
            for auth in &cfg.services {
                let Some(token) = token_from_store_auth(auth) else {
                    continue;
                };
                let Some(svc) =
                    get_debrid_service(&auth.id, token, http.clone(), stremthru.clone())
                else {
                    continue;
                };
                if !svc.supports_usenet() {
                    continue;
                }
                let file_info = FileInfo::Usenet {
                    nzb: Some(nzb_url.clone()),
                    easynews_url: None,
                    hash: item.info_hash.clone(),
                    index: item.file_idx,
                    filename: Some(item.title.clone()),
                    size: item.size,
                };
                if let Ok(playback) = generate_playback_url(PlaybackUrlRequest {
                    base_url: None,
                    store_auth: auth,
                    fallback_key: None,
                    file_info: &file_info,
                    metadata_id: raw_id,
                    filename: Some(&item.title),
                }) {
                    matched_usenet = true;
                    streams.push(Stream {
                        name: Some(format!("[{}] {}", auth.id.to_uppercase(), item.indexer)),
                        description: Some(format!("{} | {}", item.title, format_size(item.size))),
                        url: Some(playback),
                        file_idx: item.file_idx,
                        nzb_url: Some(nzb_url.clone()),
                        behavior_hints: Some(StreamBehaviorHints {
                            filename: Some(item.title.clone()),
                            video_size: item.size,
                            binge_group: Some(format!("nzb-{}", auth.id)),
                            ..Default::default()
                        }),
                        ..Default::default()
                    });
                }
            }
            if !matched_usenet {
                streams.push(Stream {
                    name: Some(format!("[NZB] {}", item.indexer)),
                    description: Some(format!("{} | {}", item.title, format_size(item.size))),
                    nzb_url: Some(nzb_url.clone()),
                    behavior_hints: Some(StreamBehaviorHints {
                        filename: Some(item.title.clone()),
                        video_size: item.size,
                        ..Default::default()
                    }),
                    ..Default::default()
                });
            }
            continue;
        }

        // Torrent item
        let Some(ref hash) = item.info_hash else {
            continue;
        };
        let hash_lower = hash.to_lowercase();

        let torrent_svcs: Vec<&StoreAuth> = cfg
            .services
            .iter()
            .filter(|a| {
                token_from_store_auth(a)
                    .and_then(|t| get_debrid_service(&a.id, t, http.clone(), stremthru.clone()))
                    .map(|s| s.supports_torrents())
                    .unwrap_or(false)
            })
            .collect();

        if torrent_svcs.is_empty() {
            // Pure P2P stream
            let seeder_str = item
                .seeders
                .map(|s| format!(" | S:{s}"))
                .unwrap_or_default();
            let seadex_badge = if item.seadex_best == Some(true) {
                " [SeaDex Best]"
            } else {
                ""
            };
            streams.push(Stream {
                name: Some(format!("[P2P] {}", item.indexer)),
                description: Some(format!(
                    "{}{seadex_badge}\n{}{seeder_str}",
                    item.title,
                    format_size(item.size)
                )),
                info_hash: Some(hash_lower),
                file_idx: item.file_idx,
                sources: if item.sources.is_empty() {
                    None
                } else {
                    Some(item.sources.clone())
                },
                behavior_hints: Some(StreamBehaviorHints {
                    filename: Some(item.title.clone()),
                    video_size: item.size,
                    ..Default::default()
                }),
                ..Default::default()
            });
            continue;
        }

        for auth in torrent_svcs {
            let cached = checks_by_service
                .get(&auth.id)
                .and_then(|m| m.get(&hash_lower))
                .map(|r| r.cached)
                .unwrap_or(false);
            if !cached && !show_uncached {
                continue;
            }
            let file_info = FileInfo::Torrent {
                hash: hash_lower.clone(),
                magnet: item.magnet.clone(),
                private_torrent: None,
                index: item.file_idx,
                filename: Some(item.title.clone()),
                size: item.size,
                sources: item.sources.clone(),
            };
            let Ok(playback_url) = generate_playback_url(PlaybackUrlRequest {
                base_url: None,
                store_auth: auth,
                fallback_key: None,
                file_info: &file_info,
                metadata_id: raw_id,
                filename: Some(&item.title),
            }) else {
                continue;
            };
            let cache_badge = if cached { "+" } else { "" };
            let seeder_str = item
                .seeders
                .map(|s| format!(" | S:{s}"))
                .unwrap_or_default();
            streams.push(Stream {
                name: Some(format!("[{}{cache_badge}] {}", auth.id.to_uppercase(), item.indexer)),
                description: Some(format!(
                    "{}\n{}{seeder_str}",
                    item.title,
                    format_size(item.size)
                )),
                url: Some(playback_url),
                file_idx: item.file_idx,
                behavior_hints: Some(StreamBehaviorHints {
                    filename: Some(item.title.clone()),
                    video_size: item.size,
                    binge_group: Some(format!("{}-{}", auth.id, item.indexer)),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
    }

    Ok(streams)
}

fn format_size(size: Option<u64>) -> String {
    let Some(bytes) = size else {
        return "Unknown".to_string();
    };
    const GB: f64 = 1024.0 * 1024.0 * 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    if (bytes as f64) >= GB {
        format!("{:.2} GB", bytes as f64 / GB)
    } else {
        format!("{:.1} MB", bytes as f64 / MB)
    }
}

fn extract_info_hash_from_magnet(magnet: &str) -> Option<String> {
    let lower = magnet.to_lowercase();
    let idx = lower.find("urn:btih:")?;
    let rest = &lower[idx + 9..];
    let end = rest.find('&').unwrap_or(rest.len());
    let candidate = &rest[..end];
    if candidate.len() == 40 {
        Some(candidate.to_string())
    } else {
        None
    }
}

pub async fn search_knaben(
    http: &reqwest::Client,
    queries: &[String],
    media_type: &str,
) -> Vec<ScrapedItem> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let cats = match media_type {
        "movie" => "3000000",
        "series" => "2000000",
        "anime" => "6000000",
        _ => "",
    };
    for q in queries.iter().take(2) {
        let mut url = format!(
            "https://api.knaben.org/v2/search?q={}&s=300&dead=false&unsafe=false",
            encode(q)
        );
        if !cats.is_empty() {
            url.push_str(&format!("&c={cats}"));
        }
        let Ok(resp) = http.get(&url).send().await else {
            continue;
        };
        let Ok(json) = resp.json::<serde_json::Value>().await else {
            continue;
        };
        if let Some(hits) = json.get("hits").and_then(|v| v.as_array()) {
            for hit in hits {
                let hash = hit
                    .get("hash")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_lowercase())
                    .or_else(|| {
                        hit.get("magnetUrl")
                            .and_then(|v| v.as_str())
                            .and_then(extract_info_hash_from_magnet)
                    });
                let Some(h) = hash else { continue };
                if !seen.insert(h.clone()) {
                    continue;
                }
                let title = hit
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Unknown")
                    .to_string();
                let seeders = hit.get("seeders").and_then(|v| v.as_u64()).map(|s| s as u32);
                let size = hit.get("bytes").and_then(|v| v.as_u64());
                let tracker = hit
                    .get("tracker")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Knaben")
                    .to_string();
                out.push(ScrapedItem {
                    title,
                    info_hash: Some(h),
                    magnet: hit
                        .get("magnetUrl")
                        .and_then(|v| v.as_str())
                        .map(String::from),
                    seeders,
                    size,
                    indexer: tracker,
                    ..Default::default()
                });
            }
        }
    }
    out
}

pub async fn search_eztv(
    http: &reqwest::Client,
    parsed_id: Option<&ParsedId>,
    queries: &[String],
) -> Vec<ScrapedItem> {
    let mut out = Vec::new();
    let imdb_digits = parsed_id
        .filter(|p| p.id_type == IdType::ImdbId)
        .map(|p| p.value.trim_start_matches("tt").to_string());
    let Some(imdb) = imdb_digits else {
        let _ = queries;
        return out;
    };
    let url = format!(
        "https://eztvx.to/api/get-torrents?imdb_id={}&limit=100&page=1",
        encode(&imdb)
    );
    let Ok(resp) = http.get(&url).send().await else {
        return out;
    };
    let Ok(json) = resp.json::<serde_json::Value>().await else {
        return out;
    };
    let target_s = parsed_id.and_then(|p| p.season.as_deref()).and_then(|s| s.parse::<u32>().ok());
    let target_e = parsed_id.and_then(|p| p.episode.as_deref()).and_then(|e| e.parse::<u32>().ok());

    if let Some(torrents) = json.get("torrents").and_then(|v| v.as_array()) {
        for t in torrents {
            if let (Some(ts), Some(te)) = (target_s, target_e) {
                let s = t
                    .get("season")
                    .and_then(|v| v.as_str())
                    .and_then(|x| x.parse::<u32>().ok());
                let e = t
                    .get("episode")
                    .and_then(|v| v.as_str())
                    .and_then(|x| x.parse::<u32>().ok());
                if s != Some(ts) || e != Some(te) {
                    continue;
                }
            }
            let Some(hash) = t.get("hash").and_then(|v| v.as_str()) else {
                continue;
            };
            let title = t
                .get("title")
                .or_else(|| t.get("filename"))
                .and_then(|v| v.as_str())
                .unwrap_or("EZTV")
                .to_string();
            let seeders = t.get("seeds").and_then(|v| v.as_u64()).map(|n| n as u32);
            let size = t
                .get("size_bytes")
                .and_then(|v| v.as_str().and_then(|s| s.parse::<u64>().ok()).or_else(|| v.as_u64()));
            out.push(ScrapedItem {
                title,
                info_hash: Some(hash.to_lowercase()),
                magnet: t
                    .get("magnet_url")
                    .and_then(|v| v.as_str())
                    .map(String::from),
                seeders,
                size,
                indexer: "EZTV".to_string(),
                ..Default::default()
            });
        }
    }
    out
}

pub async fn search_the_pirate_bay(
    http: &reqwest::Client,
    queries: &[String],
    media_type: &str,
) -> Vec<ScrapedItem> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let cat = match media_type {
        "movie" => "207,201",
        "series" => "208,205",
        _ => "200",
    };
    let zero_hash = "0000000000000000000000000000000000000000";

    for q in queries.iter().take(2) {
        let url = format!("https://apibay.org/q.php?q={}&cat={cat}", encode(q));
        let Ok(resp) = http.get(&url).send().await else {
            continue;
        };
        let Ok(arr) = resp.json::<Vec<serde_json::Value>>().await else {
            continue;
        };
        for item in arr {
            let Some(hash) = item.get("info_hash").and_then(|v| v.as_str()) else {
                continue;
            };
            let hl = hash.to_lowercase();
            if hl == zero_hash || hl.len() != 40 || !seen.insert(hl.clone()) {
                continue;
            }
            let title = item
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("TPB")
                .to_string();
            let seeders = item
                .get("seeders")
                .and_then(|v| v.as_str().and_then(|s| s.parse::<u32>().ok()).or_else(|| v.as_u64().map(|n| n as u32)));
            let size = item
                .get("size")
                .and_then(|v| v.as_str().and_then(|s| s.parse::<u64>().ok()).or_else(|| v.as_u64()));
            out.push(ScrapedItem {
                title,
                info_hash: Some(hl),
                seeders,
                size,
                indexer: "ThePirateBay".to_string(),
                ..Default::default()
            });
        }
    }
    out
}

pub async fn search_torrent_galaxy(http: &reqwest::Client, queries: &[String]) -> Vec<ScrapedItem> {
    let mut out = Vec::new();
    for q in queries.iter().take(1) {
        let url = format!(
            "https://torrentgalaxy.to/torrents.php?search={}&nox=1&sort=seeders&order=desc",
            encode(q)
        );
        let Ok(resp) = http.get(&url).send().await else {
            continue;
        };
        let Ok(body) = resp.text().await else {
            continue;
        };
        // Parse magnet links and titles cleanly if returned in HTML
        let mut cursor = body.as_str();
        while let Some(idx) = cursor.find("magnet:?xt=urn:btih:") {
            let sub = &cursor[idx..];
            let end = sub.find(['"', '\'', '<', ' ']).unwrap_or(sub.len().min(512));
            let magnet = &sub[..end];
            if let Some(hash) = extract_info_hash_from_magnet(magnet) {
                let title = magnet
                    .split("&dn=")
                    .nth(1)
                    .and_then(|s| s.split('&').next())
                    .and_then(|s| decode(s).ok().map(|d| d.into_owned()))
                    .unwrap_or_else(|| q.clone());
                out.push(ScrapedItem {
                    title,
                    info_hash: Some(hash),
                    magnet: Some(magnet.to_string()),
                    indexer: "TorrentGalaxy".to_string(),
                    ..Default::default()
                });
            }
            cursor = &sub[end..];
        }
    }
    out
}

pub async fn search_prowlarr(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    queries: &[String],
    parsed_id: Option<&ParsedId>,
    media_type: &str,
) -> Vec<ScrapedItem> {
    let Some(ref base) = cfg.url else {
        return Vec::new();
    };
    let Some(ref api_key) = cfg.api_key else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let search_type = match media_type {
        "movie" => "movie",
        "series" | "anime" => "tvsearch",
        _ => "search",
    };

    let mut q_str = queries.first().cloned().unwrap_or_default();
    if let Some(pid) = parsed_id {
        if pid.id_type == IdType::ImdbId {
            q_str = format!("{{ImdbId:{}}}", pid.value);
        }
    }

    let url = format!(
        "{}/api/v1/search?query={}&type={search_type}",
        base.trim_end_matches('/'),
        encode(&q_str)
    );
    let Ok(resp) = http.get(&url).header("X-Api-Key", api_key).send().await else {
        return out;
    };
    let Ok(arr) = resp.json::<Vec<serde_json::Value>>().await else {
        return out;
    };

    for item in arr {
        let protocol = item
            .get("protocol")
            .and_then(|v| v.as_str())
            .unwrap_or("torrent");
        let title = item
            .get("title")
            .and_then(|v| v.as_str())
            .unwrap_or("Prowlarr")
            .to_string();
        let indexer = item
            .get("indexer")
            .and_then(|v| v.as_str())
            .unwrap_or("Prowlarr")
            .to_string();
        let size = item.get("size").and_then(|v| v.as_u64());
        let seeders = item
            .get("seeders")
            .and_then(|v| v.as_u64())
            .map(|s| s as u32);

        if protocol == "usenet" {
            let nzb_url = item
                .get("downloadUrl")
                .or_else(|| item.get("guid"))
                .and_then(|v| v.as_str())
                .map(String::from);
            if nzb_url.is_some() {
                out.push(ScrapedItem {
                    title,
                    nzb_url,
                    size,
                    indexer,
                    ..Default::default()
                });
            }
        } else {
            let magnet = item
                .get("magnetUrl")
                .and_then(|v| v.as_str())
                .map(String::from);
            let hash = item
                .get("infoHash")
                .and_then(|v| v.as_str())
                .map(|s| s.to_lowercase())
                .or_else(|| magnet.as_deref().and_then(extract_info_hash_from_magnet));
            if hash.is_some() {
                out.push(ScrapedItem {
                    title,
                    info_hash: hash,
                    magnet,
                    seeders,
                    size,
                    indexer,
                    ..Default::default()
                });
            }
        }
    }
    out
}

pub fn parse_nab_xml(xml: &str, is_newznab: bool) -> Vec<ScrapedItem> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();
    let mut out = Vec::new();
    let mut current: Option<ScrapedItem> = None;
    let mut active_tag = String::new();

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if name == "item" {
                    current = Some(ScrapedItem {
                        indexer: if is_newznab {
                            "Newznab".to_string()
                        } else {
                            "Torznab".to_string()
                        },
                        ..Default::default()
                    });
                } else if let Some(ref mut item) = current {
                    active_tag = name.clone();
                    apply_nab_attrs(item, &name, e.attributes(), is_newznab);
                }
            }
            Ok(Event::Empty(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if let Some(ref mut item) = current {
                    apply_nab_attrs(item, &name, e.attributes(), is_newznab);
                }
            }
            Ok(Event::Text(t)) => {
                if let Some(ref mut item) = current {
                    if let Ok(text) = t.unescape() {
                        match active_tag.as_str() {
                            "title" => item.title = text.into_owned(),
                            "link" => {
                                let v = text.into_owned();
                                if is_newznab && item.nzb_url.is_none() {
                                    item.nzb_url = Some(v);
                                } else if !is_newznab && v.starts_with("magnet:") {
                                    item.info_hash = item
                                        .info_hash
                                        .take()
                                        .or_else(|| extract_info_hash_from_magnet(&v));
                                    item.magnet = Some(v);
                                }
                            }
                            "size" if item.size.is_none() => {
                                item.size = text.parse::<u64>().ok();
                            }
                            _ => {}
                        }
                    }
                }
            }
            Ok(Event::End(e)) => {
                let name = String::from_utf8_lossy(e.local_name().as_ref()).to_string();
                if name == "item" {
                    if let Some(item) = current.take() {
                        if !item.title.is_empty()
                            && (item.info_hash.is_some() || item.nzb_url.is_some())
                        {
                            out.push(item);
                        }
                    }
                }
                active_tag.clear();
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
        buf.clear();
    }

    out
}

fn apply_nab_attrs<'a>(
    item: &mut ScrapedItem,
    tag_name: &str,
    attrs: quick_xml::events::attributes::Attributes<'a>,
    is_newznab: bool,
) {
    if tag_name == "enclosure" {
        for attr in attrs.flatten() {
            let k = String::from_utf8_lossy(attr.key.local_name().as_ref()).to_string();
            let v = String::from_utf8_lossy(&attr.value).to_string();
            if k == "url" {
                if is_newznab {
                    item.nzb_url = Some(v);
                } else if v.starts_with("magnet:") {
                    item.info_hash = item
                        .info_hash
                        .take()
                        .or_else(|| extract_info_hash_from_magnet(&v));
                    item.magnet = Some(v);
                }
            } else if k == "length" && item.size.is_none() {
                item.size = v.parse::<u64>().ok();
            }
        }
    } else if tag_name == "attr" {
        let mut attr_name = String::new();
        let mut attr_val = String::new();
        for attr in attrs.flatten() {
            let k = String::from_utf8_lossy(attr.key.local_name().as_ref()).to_string();
            let v = String::from_utf8_lossy(&attr.value).to_string();
            if k == "name" {
                attr_name = v;
            } else if k == "value" {
                attr_val = v;
            }
        }
        match attr_name.as_str() {
            "infohash" => item.info_hash = Some(attr_val.to_lowercase()),
            "magneturl" => {
                item.info_hash = item
                    .info_hash
                    .take()
                    .or_else(|| extract_info_hash_from_magnet(&attr_val));
                item.magnet = Some(attr_val);
            }
            "seeders" => item.seeders = attr_val.parse::<u32>().ok(),
            "size" => item.size = attr_val.parse::<u64>().ok(),
            _ => {}
        }
    }
}

pub async fn search_torznab(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    queries: &[String],
    parsed_id: Option<&ParsedId>,
    media_type: &str,
) -> Vec<ScrapedItem> {
    search_nab_endpoint(http, cfg, queries, parsed_id, media_type, false).await
}

pub async fn search_newznab(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    queries: &[String],
    parsed_id: Option<&ParsedId>,
    media_type: &str,
) -> Vec<ScrapedItem> {
    search_nab_endpoint(http, cfg, queries, parsed_id, media_type, true).await
}

async fn search_nab_endpoint(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    queries: &[String],
    parsed_id: Option<&ParsedId>,
    media_type: &str,
    is_newznab: bool,
) -> Vec<ScrapedItem> {
    let Some(ref base) = cfg.url else {
        return Vec::new();
    };
    let Some(ref api_key) = cfg.api_key else {
        return Vec::new();
    };

    let t_mode = match media_type {
        "movie" => "movie",
        "series" => "tvsearch",
        _ => "search",
    };
    let sep = if base.contains('?') { '&' } else { '?' };
    let mut url = format!("{base}{sep}t={t_mode}&apikey={}", encode(api_key));

    if let Some(pid) = parsed_id {
        if pid.id_type == IdType::ImdbId {
            let digits = pid.value.trim_start_matches("tt");
            url.push_str(&format!("&imdbid={digits}"));
        } else if let Some(q) = queries.first() {
            url.push_str(&format!("&q={}", encode(q)));
        }
        if let Some(ref s) = pid.season {
            url.push_str(&format!("&season={s}"));
        }
        if let Some(ref e) = pid.episode {
            url.push_str(&format!("&ep={e}"));
        }
    } else if let Some(q) = queries.first() {
        url.push_str(&format!("&q={}", encode(q)));
    }

    let Ok(resp) = http.get(&url).send().await else {
        return Vec::new();
    };
    let Ok(xml) = resp.text().await else {
        return Vec::new();
    };
    parse_nab_xml(&xml, is_newznab)
}

pub async fn search_seadex(
    http: &reqwest::Client,
    meta_svc: &MetadataService,
    parsed_id: Option<&ParsedId>,
) -> Vec<ScrapedItem> {
    let Some(pid) = parsed_id else {
        return Vec::new();
    };
    let anilist_id = if pid.id_type == IdType::AnilistId {
        pid.value.parse::<u64>().ok()
    } else {
        meta_svc
            .lookup_anime_entry(pid.id_type, &pid.value)
            .await
            .and_then(|e| e.anilist_id)
    };
    let Some(aid) = anilist_id else {
        return Vec::new();
    };
    let torrents = SeaDexDataset::get_by_anilist_id(http, aid).await;
    torrents
        .into_iter()
        .filter(|t| !t.info_hash.is_empty())
        .map(|t| ScrapedItem {
            title: format!(
                "[{}] {}",
                t.release_group.as_deref().unwrap_or("SeaDex"),
                t.info_hash
            ),
            info_hash: Some(t.info_hash.to_lowercase()),
            indexer: "SeaDex".to_string(),
            seadex_best: Some(t.is_best),
            ..Default::default()
        })
        .collect()
}

pub async fn search_easynews(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    queries: &[String],
) -> Vec<ScrapedItem> {
    let (Some(ref user), Some(ref pass)) = (&cfg.username, &cfg.password) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let Some(q) = queries.first() else {
        return out;
    };
    let url = format!(
        "https://members.easynews.com/2.0/search/solr-search/advanced?fly=2&sb=1&pno=1&pby=50&u=1&chxu=1&chxgx=1&st=adv&safeO=0&sbj={}",
        encode(q)
    );
    let Ok(resp) = http.get(&url).basic_auth(user, Some(pass)).send().await else {
        return out;
    };
    let Ok(json) = resp.json::<serde_json::Value>().await else {
        return out;
    };
    let dl_url = json
        .get("downURL")
        .and_then(|v| v.as_str())
        .unwrap_or("https://members.easynews.com/dl");
    let dl_farm = json
        .get("dlFarm")
        .and_then(|v| v.as_str())
        .unwrap_or("auto");
    let dl_port = json
        .get("dlPort")
        .and_then(|v| v.as_u64())
        .unwrap_or(443);

    if let Some(arr) = json.get("data").and_then(|v| v.as_array()) {
        for item in arr {
            let hash = item
                .get("0")
                .or_else(|| item.get("hash"))
                .and_then(|v| v.as_str());
            let title = item
                .get("10")
                .or_else(|| item.get("fn"))
                .and_then(|v| v.as_str())
                .unwrap_or("Easynews")
                .to_string();
            let ext = item
                .get("11")
                .or_else(|| item.get("ext"))
                .and_then(|v| v.as_str())
                .unwrap_or(".mkv");
            let size = item.get("size").and_then(|v| v.as_u64());
            let Some(h) = hash else { continue };
            let stream_url = format!(
                "{dl_url}/{dl_farm}/{dl_port}/{h}{ext}/{}",
                encode(&format!("{title}{ext}"))
            );
            out.push(ScrapedItem {
                title: format!("{title}{ext}"),
                direct_url: Some(stream_url),
                size,
                indexer: "Easynews".to_string(),
                ..Default::default()
            });
        }
    }
    out
}

pub async fn search_library(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    title: &str,
) -> Vec<ScrapedItem> {
    let mut out = Vec::new();
    let lower_title = title.to_lowercase();
    for auth in &cfg.services {
        let Some(token) = token_from_store_auth(auth) else {
            continue;
        };
        let Some(svc) = get_debrid_service(
            &auth.id,
            token,
            http.clone(),
            GLOBAL_CONFIG.stremthru_url.clone(),
        ) else {
            continue;
        };
        if let Ok(items) = svc.list_library().await {
            for item in items {
                if !lower_title.is_empty() && !item.name.to_lowercase().contains(&lower_title) {
                    continue;
                }
                if let Some(url) = item.url {
                    out.push(ScrapedItem {
                        title: item.name,
                        direct_url: Some(url),
                        info_hash: item.info_hash,
                        size: item.size,
                        indexer: format!("Library ({})", auth.id),
                        ..Default::default()
                    });
            } else if let Some(hash) = item.info_hash {
                    out.push(ScrapedItem {
                        title: item.name,
                        info_hash: Some(hash),
                        size: item.size,
                        indexer: format!("Library ({})", auth.id),
                        ..Default::default()
                    });
                }
            }
        }
    }
    out
}

pub async fn search_therarbg(http: &reqwest::Client, queries: &[String]) -> Vec<ScrapedItem> {
    let Some(query) = queries.first() else {
        return Vec::new();
    };
    let url = format!("https://therarbg.to/get-posts/keywords:{}/?format=json", encode(query));
    let Ok(resp) = http.get(&url).timeout(std::time::Duration::from_secs(10)).send().await else {
        return Vec::new();
    };
    let Ok(body) = resp.json::<serde_json::Value>().await else {
        return Vec::new();
    };
    body.get("results")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let title = item.get("n").or_else(|| item.get("name")).and_then(|v| v.as_str())?;
            let hash = item.get("h").or_else(|| item.get("info_hash")).and_then(|v| v.as_str())?;
            Some(ScrapedItem {
                title: title.to_string(),
                info_hash: Some(hash.to_lowercase()),
                seeders: item.get("se").and_then(|v| v.as_u64()).map(|n| n as u32),
                size: item.get("s").and_then(|v| v.as_u64()),
                indexer: "TheRARBG".to_string(),
                ..Default::default()
            })
        })
        .collect()
}

pub async fn search_torbox_builtin(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    parsed_id: Option<&ParsedId>,
    queries: &[String],
) -> Vec<ScrapedItem> {
    let api_key = cfg.api_key.as_deref().or_else(|| {
        cfg.services
            .iter()
            .find(|s| s.id == "torbox")
            .and_then(|s| s.credentials.get("apiKey").map(|v| v.as_str()))
    });
    let id_part = parsed_id
        .filter(|p| matches!(p.id_type, IdType::ImdbId))
        .map(|p| format!("imdb:{}", p.value))
        .unwrap_or_else(|| queries.first().cloned().unwrap_or_default());
    if id_part.is_empty() {
        return Vec::new();
    }
    let url = format!("https://search-api.torbox.app/torrents/{}", encode(&id_part));
    let mut req = http.get(&url).timeout(std::time::Duration::from_secs(10));
    if let Some(k) = api_key {
        req = req.bearer_auth(k);
    }
    let Ok(resp) = req.send().await else {
        return Vec::new();
    };
    let Ok(val) = resp.json::<serde_json::Value>().await else {
        return Vec::new();
    };
    val.pointer("/data/torrents")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
        .filter_map(|t| {
            let title = t.get("raw_title").or_else(|| t.get("title")).and_then(|v| v.as_str())?;
            let hash = t.get("hash").and_then(|v| v.as_str())?;
            Some(ScrapedItem {
                title: title.to_string(),
                info_hash: Some(hash.to_lowercase()),
                seeders: t.get("last_known_seeders").and_then(|v| v.as_u64()).map(|n| n as u32),
                size: t.get("size").and_then(|v| v.as_u64()),
                indexer: "TorBox Search".to_string(),
                ..Default::default()
            })
        })
        .collect()
}

pub async fn search_tsukihime(http: &reqwest::Client, queries: &[String]) -> Vec<ScrapedItem> {
    let Some(query) = queries.first() else {
        return Vec::new();
    };
    let url = format!("https://feed.animetosho.org/json?q={}", encode(query));
    let Ok(resp) = http.get(&url).timeout(std::time::Duration::from_secs(10)).send().await else {
        return Vec::new();
    };
    let Ok(arr) = resp.json::<Vec<serde_json::Value>>().await else {
        return Vec::new();
    };
    arr.into_iter()
        .filter_map(|item| {
            let title = item.get("title").and_then(|v| v.as_str())?;
            let hash = item.get("info_hash").and_then(|v| v.as_str())?;
            Some(ScrapedItem {
                title: title.to_string(),
                info_hash: Some(hash.to_lowercase()),
                seeders: item.get("seeders").and_then(|v| v.as_u64()).map(|n| n as u32),
                size: item.get("total_size").and_then(|v| v.as_u64()),
                indexer: "Tsukihime".to_string(),
                ..Default::default()
            })
        })
        .collect()
}

pub async fn search_xtream(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    queries: &[String],
) -> Vec<ScrapedItem> {
    let Some(base) = cfg.url.as_deref().map(|u| u.trim_end_matches('/')) else {
        return Vec::new();
    };
    let (Some(u), Some(p)) = (cfg.username.as_deref(), cfg.password.as_deref()) else {
        return Vec::new();
    };
    let api_url = format!("{base}/player_api.php?username={}&password={}&action=get_live_streams", encode(u), encode(p));
    let Ok(resp) = http.get(&api_url).timeout(std::time::Duration::from_secs(10)).send().await else {
        return Vec::new();
    };
    let Ok(arr) = resp.json::<Vec<serde_json::Value>>().await else {
        return Vec::new();
    };
    let needle = queries.first().map(|s| s.to_lowercase()).unwrap_or_default();
    arr.into_iter()
        .filter_map(|item| {
            let name = item.get("name").and_then(|v| v.as_str())?;
            if !needle.is_empty() && !name.to_lowercase().contains(&needle) {
                return None;
            }
            let sid = item.get("stream_id").and_then(|v| v.as_u64())?;
            Some(ScrapedItem {
                title: name.to_string(),
                direct_url: Some(format!("{base}/{}/{}/{sid}.ts", encode(u), encode(p))),
                indexer: "Xtream".to_string(),
                ..Default::default()
            })
        })
        .take(25)
        .collect()
}

pub async fn search_m3u(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    queries: &[String],
) -> Vec<ScrapedItem> {
    let Some(url) = cfg.url.as_deref() else {
        return Vec::new();
    };
    let Ok(resp) = http.get(url).timeout(std::time::Duration::from_secs(10)).send().await else {
        return Vec::new();
    };
    let Ok(text) = resp.text().await else {
        return Vec::new();
    };
    let needle = queries.first().map(|s| s.to_lowercase()).unwrap_or_default();
    let mut out = Vec::new();
    let mut pending_title: Option<String> = None;
    for line in text.lines().map(str::trim) {
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXTINF:") {
            pending_title = rest.split(',').nth(1).map(|s| s.trim().to_string());
        } else if !line.starts_with('#') {
            let title = pending_title.take().unwrap_or_else(|| "Channel".to_string());
            if needle.is_empty() || title.to_lowercase().contains(&needle) {
                out.push(ScrapedItem {
                    title,
                    direct_url: Some(line.to_string()),
                    indexer: "M3U".to_string(),
                    ..Default::default()
                });
                if out.len() >= 25 {
                    break;
                }
            }
        }
    }
    out
}

pub async fn gdrive_access_token(
    http: &reqwest::Client,
    cfg_val: &serde_json::Value,
) -> Option<String> {
    if let Some(rt) = cfg_val.get("refreshToken").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
        if let (Some(cid), Some(csec)) = (
            GLOBAL_CONFIG.google_client_id.as_deref(),
            GLOBAL_CONFIG.google_client_secret.as_deref(),
        ) {
            if let Ok(resp) = http
                .post("https://oauth2.googleapis.com/token")
                .form(&[
                    ("refresh_token", rt),
                    ("client_id", cid),
                    ("client_secret", csec),
                    ("grant_type", "refresh_token"),
                ])
                .timeout(std::time::Duration::from_secs(10))
                .send()
                .await
            {
                if let Ok(val) = resp.json::<serde_json::Value>().await {
                    if let Some(tok) = val.get("access_token").and_then(|v| v.as_str()) {
                        return Some(tok.to_string());
                    }
                }
            }
        }
    }
    cfg_val
        .get("accessToken")
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

pub async fn gdrive_list_files(
    http: &reqwest::Client,
    cfg_val: &serde_json::Value,
    search: Option<&str>,
) -> Vec<serde_json::Value> {
    let Some(token) = gdrive_access_token(http, cfg_val).await else {
        return Vec::new();
    };
    let mut query = "trashed = false and mimeType contains 'video/'".to_string();
    if let Some(s) = search.filter(|x| !x.is_empty()) {
        let escaped = s.replace('\'', "\\'");
        query.push_str(&format!(" and name contains '{escaped}'"));
    }
    let url = format!(
        "https://www.googleapis.com/drive/v3/files?q={}&fields=files(id,name,size,mimeType)&pageSize=50",
        encode(&query)
    );
    let Ok(resp) = http
        .get(&url)
        .bearer_auth(&token)
        .timeout(std::time::Duration::from_secs(10))
        .send()
        .await
    else {
        return Vec::new();
    };
    let Ok(val) = resp.json::<serde_json::Value>().await else {
        return Vec::new();
    };
    val.get("files")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default()
}

pub async fn search_gdrive(
    http: &reqwest::Client,
    cfg: &BuiltinAddonConfig,
    queries: &[String],
) -> Vec<ScrapedItem> {
    let mut cfg_val = serde_json::json!({});
    if let Some(ref rt) = cfg.refresh_token {
        cfg_val["refreshToken"] = serde_json::json!(rt);
    }
    if let Some(ref at) = cfg.access_token {
        cfg_val["accessToken"] = serde_json::json!(at);
    }
    let Some(token) = gdrive_access_token(http, &cfg_val).await else {
        return Vec::new();
    };
    let mut headers_map = HashMap::new();
    headers_map.insert("Authorization".to_string(), format!("Bearer {token}"));
    let proxy_headers = ProxyHeaders {
        request: Some(headers_map),
        ..Default::default()
    };

    let mut seen_ids = HashSet::new();
    let mut out = Vec::new();
    let query_terms: Vec<Option<&str>> = if queries.is_empty() {
        vec![None]
    } else {
        queries.iter().take(2).map(|q| Some(q.as_str())).collect()
    };
    for term in query_terms {
        let mut q = if cfg.include_audio_files == Some(true) {
            "trashed = false and (mimeType contains 'video/' or mimeType contains 'audio/')".to_string()
        } else {
            "trashed = false and mimeType contains 'video/'".to_string()
        };
        if let Some(s) = term.filter(|x| !x.is_empty()) {
            let escaped = s.replace('\'', "\\'");
            q.push_str(&format!(" and name contains '{escaped}'"));
        }
        let url = format!(
            "https://www.googleapis.com/drive/v3/files?q={}&corpora=allDrives&includeItemsFromAllDrives=true&supportsAllDrives=true&fields=files(id,name,size,mimeType)&pageSize=50",
            encode(&q)
        );
        let Ok(resp) = http
            .get(&url)
            .bearer_auth(&token)
            .timeout(std::time::Duration::from_secs(10))
            .send()
            .await
        else {
            continue;
        };
        let Ok(val) = resp.json::<serde_json::Value>().await else {
            continue;
        };
        for f in val
            .get("files")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default()
        {
            let Some(fid) = f.get("id").and_then(|v| v.as_str()) else {
                continue;
            };
            if !seen_ids.insert(fid.to_string()) {
                continue;
            }
            let title = f
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or(fid)
                .to_string();
            let size = f
                .get("size")
                .and_then(|v| v.as_str().and_then(|s| s.parse::<u64>().ok()).or_else(|| v.as_u64()));
            out.push(ScrapedItem {
                title,
                direct_url: Some(format!(
                    "https://www.googleapis.com/drive/v3/files/{fid}?alt=media&acknowledgeAbuse=true"
                )),
                size,
                indexer: "GDrive".to_string(),
                proxy_headers: Some(proxy_headers.clone()),
                ..Default::default()
            });
        }
    }
    out
}
