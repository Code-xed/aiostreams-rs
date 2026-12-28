use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;

use crate::builtins::{encode_builtin_config, BuiltinAddonConfig};
use crate::config::GLOBAL_CONFIG;
use crate::constants::{BUILTIN_SUPPORTED_SERVICES, RESOURCES, STREAM_TYPES};
use crate::crypto::get_simple_text_hash;
use crate::error::{ApiError, ErrorCode};
use crate::models::{Addon, Preset, PresetRef, UserData};

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PresetMetadata {
    pub id: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub supported_resources: &'static [&'static str],
    pub supported_stream_types: &'static [&'static str],
    pub supported_services: &'static [&'static str],
    pub builtin: bool,
    pub category: &'static str,
    pub default_url: &'static str,
}

static PRESET_REGISTRY: &[PresetMetadata] = &[
    PresetMetadata {
        id: "custom",
        name: "Custom Addon",
        description: "Add any external Stremio addon by its manifest.json URL",
        supported_resources: RESOURCES,
        supported_stream_types: STREAM_TYPES,
        supported_services: &[],
        builtin: false,
        category: "other",
        default_url: "",
    },
    PresetMetadata {
        id: "torrentio",
        name: "Torrentio",
        description: "Provides torrent streams from scraped torrent providers",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: &[
            "realdebrid",
            "alldebrid",
            "premiumize",
            "debridlink",
            "torbox",
            "offcloud",
            "putio",
        ],
        builtin: false,
        category: "streams",
        default_url: "https://torrentio.strem.fun",
    },
    PresetMetadata {
        id: "comet",
        name: "Comet",
        description: "Stremio's fastest torrent/debrid search addon",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: &[
            "realdebrid",
            "alldebrid",
            "premiumize",
            "debridlink",
            "torbox",
            "offcloud",
            "easydebrid",
        ],
        builtin: false,
        category: "streams",
        default_url: "https://comet.elfhosted.com",
    },
    PresetMetadata {
        id: "mediafusion",
        name: "MediaFusion",
        description: "Universal Stremio addon supporting torrents, debrid, and live streams",
        supported_resources: &["stream", "catalog", "meta"],
        supported_stream_types: &["p2p", "debrid", "live"],
        supported_services: &[
            "realdebrid",
            "alldebrid",
            "premiumize",
            "debridlink",
            "torbox",
            "offcloud",
            "pikpak",
            "seedr",
            "easydebrid",
        ],
        builtin: false,
        category: "streams",
        default_url: "https://mediafusion.elfhosted.com",
    },
    PresetMetadata {
        id: "jackettio",
        name: "Jackettio",
        description: "Streams torrents via Jackett and debrid services",
        supported_resources: &["stream"],
        supported_stream_types: &["debrid"],
        supported_services: &["realdebrid", "alldebrid", "premiumize", "debridlink", "torbox"],
        builtin: false,
        category: "streams",
        default_url: "https://jackettio.elfhosted.com",
    },
    PresetMetadata {
        id: "stremthru-torz",
        name: "StremThru Torz",
        description: "StremThru torrent indexer and debrid resolver",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: &[
            "realdebrid",
            "alldebrid",
            "premiumize",
            "debridlink",
            "torbox",
            "easydebrid",
            "offcloud",
            "pikpak",
        ],
        builtin: false,
        category: "streams",
        default_url: "https://stremthru.13377001.xyz/stremio/torz",
    },
    PresetMetadata {
        id: "stremthru-store",
        name: "StremThru Store",
        description: "Browse and stream items directly from your debrid store library",
        supported_resources: &["stream", "catalog", "meta"],
        supported_stream_types: &["debrid"],
        supported_services: &[
            "realdebrid",
            "alldebrid",
            "premiumize",
            "debridlink",
            "torbox",
            "easydebrid",
            "offcloud",
            "pikpak",
        ],
        builtin: false,
        category: "streams",
        default_url: "https://stremthru.13377001.xyz/stremio/store",
    },
    PresetMetadata {
        id: "peerflix",
        name: "Peerflix",
        description: "Multilingual torrent and debrid stream addon",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: &["realdebrid", "alldebrid", "premiumize", "debridlink", "torbox"],
        builtin: false,
        category: "streams",
        default_url: "https://peerflix.mov",
    },
    PresetMetadata {
        id: "torrents-db",
        name: "TorrentsDB",
        description: "High-speed torrent and debrid provider for Stremio",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: &["realdebrid", "alldebrid", "premiumize", "debridlink", "torbox"],
        builtin: false,
        category: "streams",
        default_url: "https://torrentsdb.com",
    },
    PresetMetadata {
        id: "nuvio-streams",
        name: "Nuvio Streams",
        description: "Direct HTTP streams from multiple web sources",
        supported_resources: &["stream"],
        supported_stream_types: &["http"],
        supported_services: &[],
        builtin: false,
        category: "streams",
        default_url: "https://nuviostreams.hayd.uk",
    },
    PresetMetadata {
        id: "cinemeta",
        name: "Cinemeta",
        description: "Official Stremio catalog and metadata provider for movies and series",
        supported_resources: &["catalog", "meta"],
        supported_stream_types: &[],
        supported_services: &[],
        builtin: false,
        category: "meta",
        default_url: "https://v3-cinemeta.strem.io",
    },
    PresetMetadata {
        id: "tmdb-addon",
        name: "TMDB",
        description: "The Movie Database catalogs and metadata",
        supported_resources: &["catalog", "meta"],
        supported_stream_types: &[],
        supported_services: &[],
        builtin: false,
        category: "meta",
        default_url: "https://tmdb.elfhosted.com",
    },
    PresetMetadata {
        id: "opensubtitles",
        name: "OpenSubtitles v3",
        description: "Subtitles from OpenSubtitles",
        supported_resources: &["subtitles"],
        supported_stream_types: &[],
        supported_services: &[],
        builtin: false,
        category: "subtitles",
        default_url: "https://opensubtitles-v3.strem.io",
    },
    // Built-in addons hosted inside AIOStreams-RS under /builtins/<name>
    PresetMetadata {
        id: "knaben",
        name: "Knaben",
        description: "Built-in Knaben torrent search engine",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "eztv",
        name: "EZTV",
        description: "Built-in EZTV TV torrent search",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "the-pirate-bay",
        name: "The Pirate Bay",
        description: "Built-in TPB API torrent search",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "torrent-galaxy",
        name: "TorrentGalaxy",
        description: "Built-in TorrentGalaxy search",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "prowlarr",
        name: "Prowlarr",
        description: "Built-in Prowlarr indexer integration",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid", "usenet"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "torznab",
        name: "Torznab",
        description: "Built-in generic Torznab indexer integration",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "newznab",
        name: "Newznab",
        description: "Built-in generic Newznab Usenet indexer integration",
        supported_resources: &["stream"],
        supported_stream_types: &["usenet", "stremio-usenet"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "seadex",
        name: "SeaDex",
        description: "Built-in SeaDex curated anime release indexer",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "easynews-search",
        name: "Easynews Search",
        description: "Built-in Easynews Usenet search addon",
        supported_resources: &["stream"],
        supported_stream_types: &["usenet"],
        supported_services: &["easynews"],
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "gdrive",
        name: "Google Drive",
        description: "Built-in Google Drive library addon",
        supported_resources: &["stream", "catalog", "meta"],
        supported_stream_types: &["http"],
        supported_services: &[],
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "library",
        name: "Debrid Library",
        description: "Built-in debrid cloud library catalog and stream provider",
        supported_resources: &["stream", "catalog", "meta"],
        supported_stream_types: &["debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "torbox-search",
        name: "TorBox Search",
        description: "Built-in TorBox global torrent & usenet search addon",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "therarbg",
        name: "TheRARBG",
        description: "Built-in TheRARBG torrent search addon",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "tsukihime",
        name: "Tsukihime",
        description: "Built-in anime release search addon",
        supported_resources: &["stream"],
        supported_stream_types: &["p2p", "debrid"],
        supported_services: BUILTIN_SUPPORTED_SERVICES,
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "xtream",
        name: "Xtream IPTV",
        description: "Built-in Xtream Codes live & VOD provider",
        supported_resources: &["stream", "catalog"],
        supported_stream_types: &["live"],
        supported_services: &[],
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "m3u",
        name: "M3U Playlist",
        description: "Built-in M3U / IPTV playlist stream provider",
        supported_resources: &["stream", "catalog"],
        supported_stream_types: &["live"],
        supported_services: &[],
        builtin: true,
        category: "streams",
        default_url: "",
    },
    PresetMetadata {
        id: "livetv",
        name: "Live TV",
        description: "Built-in Live TV M3U provider",
        supported_resources: &["stream", "catalog"],
        supported_stream_types: &["live"],
        supported_services: &[],
        builtin: true,
        category: "streams",
        default_url: "",
    },
];

pub struct PresetManager;

impl PresetManager {
    pub fn list_all() -> &'static [PresetMetadata] {
        PRESET_REGISTRY
    }

    pub fn get(preset_type: &str) -> Option<&'static PresetMetadata> {
        PRESET_REGISTRY.iter().find(|p| p.id == preset_type)
    }

    pub fn generate_addons(user_data: &UserData, preset: &Preset) -> Result<Vec<Addon>, ApiError> {
        let meta = Self::get(&preset.preset_type);
        let default_name = meta.map(|m| m.name).unwrap_or(preset.preset_type.as_str());
        let name = preset
            .options
            .get("name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(default_name)
            .to_string();

        let timeout = preset
            .options
            .get("timeout")
            .and_then(|v| v.as_u64())
            .unwrap_or(GLOBAL_CONFIG.default_timeout_ms);

        let resources = preset
            .options
            .get("resources")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            });

        let media_types = preset
            .options
            .get("mediaTypes")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            });

        let format_passthrough = preset
            .options
            .get("formatPassthrough")
            .and_then(|v| v.as_bool());
        let result_passthrough = preset
            .options
            .get("resultPassthrough")
            .and_then(|v| v.as_bool());
        let pin_position = preset
            .options
            .get("pinPosition")
            .and_then(|v| v.as_str())
            .map(String::from);

        let base_manifest_url = if let Some(url) = preset
            .options
            .get("manifestUrl")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            normalize_manifest_url(url)
        } else if let Some(m) = meta {
            if m.builtin {
                let slug = match m.id {
                    "easynews-search" => "easynews",
                    other => other,
                };
                let cfg = BuiltinAddonConfig::from_user_and_options(user_data, &preset.options);
                let encoded = encode_builtin_config(&cfg)?;
                format!(
                    "{}/builtins/{slug}/{}/manifest.json",
                    GLOBAL_CONFIG.internal_url,
                    urlencoding::encode(&encoded)
                )
            } else if let Some(url) = preset
                .options
                .get("url")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                normalize_manifest_url(url)
            } else if !m.default_url.is_empty() {
                build_preset_manifest_url(m.id, m.default_url, user_data, &preset.options)
            } else {
                return Err(ApiError::with_message(
                    ErrorCode::BadRequest,
                    format!("Missing manifest URL for preset '{}'", preset.preset_type),
                ));
            }
        } else if let Some(url) = preset
            .options
            .get("url")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            normalize_manifest_url(url)
        } else {
            return Err(ApiError::with_message(
                ErrorCode::BadRequest,
                format!("Unknown preset type '{}'", preset.preset_type),
            ));
        };

        let instance_id = format!(
            "{}{}",
            preset.instance_id,
            &get_simple_text_hash(&base_manifest_url)[..4]
        );

        let headers = preset
            .options
            .get("headers")
            .and_then(|v| serde_json::from_value::<HashMap<String, String>>(v.clone()).ok());

        Ok(vec![Addon {
            instance_id: Some(instance_id),
            preset: PresetRef {
                id: preset.instance_id.clone(),
                preset_type: preset.preset_type.clone(),
                options: preset.options.clone(),
            },
            manifest_url: base_manifest_url,
            enabled: preset.enabled,
            resources,
            media_types,
            name,
            identifier: preset
                .options
                .get("identifier")
                .and_then(|v| v.as_str())
                .map(String::from),
            display_identifier: preset
                .options
                .get("displayIdentifier")
                .and_then(|v| v.as_str())
                .map(String::from),
            timeout,
            library: preset.options.get("library").and_then(|v| v.as_bool()),
            format_passthrough,
            result_passthrough,
            pin_position,
            service_wrapped: None,
            headers,
            ip: user_data.ip.clone(),
        }])
    }
}

fn normalize_manifest_url(raw: &str) -> String {
    let url = raw.trim().replace("stremio://", "https://");
    if url.ends_with("/manifest.json") || url.ends_with("manifest.json") {
        url
    } else {
        format!("{}/manifest.json", url.trim_end_matches('/'))
    }
}

fn build_preset_manifest_url(
    preset_id: &str,
    default_base: &str,
    user_data: &UserData,
    options: &HashMap<String, Value>,
) -> String {
    let base = options
        .get("baseUrl")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(default_base)
        .trim_end_matches('/');

    // Find first enabled matching service credential for external addons like Torrentio.
    let active_service = user_data
        .services
        .as_ref()
        .and_then(|svcs| svcs.iter().find(|s| s.enabled.unwrap_or(true)));

    if preset_id == "torrentio" {
        if let Some(svc) = active_service {
            if let Some(api_key) = svc.credentials.get("apiKey").and_then(|v| v.as_str()) {
                if !api_key.is_empty() {
                    return format!("{base}/{svc_id}={api_key}/manifest.json", svc_id = svc.id);
                }
            }
        }
    }

    format!("{base}/manifest.json")
}
