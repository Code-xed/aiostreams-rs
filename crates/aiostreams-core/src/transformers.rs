use serde::Serialize;

use crate::config::GLOBAL_CONFIG;
use crate::constants::DEFAULT_AUTO_PLAY_ATTRIBUTES;
use crate::formatter::{Formatter, FormatterContext};
use crate::models::{
    AioStream, AioStreamResponse, AioStreamsError, AioStreamsResponse, ParsedStream, ProxyHeaders,
    StatEntry, Stream, StreamData, UserData,
};

pub struct StremioTransformer {
    user_data: UserData,
}

#[derive(Debug, Clone, Default)]
pub struct TransformStreamOptions {
    pub provide_stream_data: bool,
    pub disable_autoplay: bool,
}

#[derive(Debug, Clone)]
pub struct StreamsDataPayload {
    pub streams: Vec<ParsedStream>,
    pub statistics: Vec<StatEntry>,
}

impl StremioTransformer {
    pub fn new(user_data: UserData) -> Self {
        Self { user_data }
    }

    pub fn show_error(&self, resource: &str, errors: &[AioStreamsError]) -> bool {
        if errors.is_empty() || self.user_data.hide_errors == Some(true) {
            return false;
        }
        if let Some(ref hidden) = self.user_data.hide_errors_for_resources {
            if hidden.iter().any(|r| r == resource) {
                return false;
            }
        }
        true
    }

    pub fn create_error_stream(title: Option<&str>, description: Option<&str>) -> AioStream {
        Stream {
            name: Some(
                title
                    .map(|t| format!("[❌] {t}"))
                    .unwrap_or_else(|| format!("[❌] {}", GLOBAL_CONFIG.addon_name)),
            ),
            description: Some(description.unwrap_or("Unknown error").to_string()),
            external_url: Some("https://github.com/Viren070/AIOStreams".to_string()),
            stream_data: Some(StreamData {
                stream_type: Some("error".to_string()),
                error: Some(crate::models::StreamErrorInfo {
                    title: title.unwrap_or("Error").to_string(),
                    description: description.unwrap_or("Unknown error").to_string(),
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    pub fn create_dynamic_error(resource: &str, error_description: &str) -> AioStreamResponse {
        let _ = resource;
        AioStreamResponse {
            streams: vec![Self::create_error_stream(None, Some(error_description))],
        }
    }

    pub fn transform_streams(
        &self,
        response: &AioStreamsResponse<StreamsDataPayload>,
        formatter_ctx: FormatterContext,
        opts: TransformStreamOptions,
    ) -> AioStreamResponse {
        let formatter = Formatter::from_context(formatter_ctx);
        let mut out: Vec<AioStream> = Vec::with_capacity(response.data.streams.len());

        for (idx, stream) in response.data.streams.iter().enumerate() {
            out.push(self.convert_parsed_stream(stream, &formatter, idx, &opts));
        }

        if self.show_error("stream", &response.errors) {
            for err in &response.errors {
                out.push(Self::create_error_stream(
                    err.title.as_deref(),
                    err.description.as_deref(),
                ));
            }
        }

        let to_stat = |st: &StatEntry| -> AioStream {
            Stream {
                name: Some(st.title.clone()),
                description: Some(st.description.clone()),
                external_url: Some("https://github.com/Viren070/AIOStreams".to_string()),
                stream_data: Some(StreamData {
                    stream_type: Some("statistic".to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            }
        };

        let position_bottom = self
            .user_data
            .statistics
            .as_ref()
            .and_then(|s| s.position.as_deref())
            .unwrap_or("bottom")
            == "bottom";

        let forced_stats: Vec<AioStream> = response
            .data
            .statistics
            .iter()
            .filter(|s| s.forced == Some(true))
            .map(to_stat)
            .collect();
        if !forced_stats.is_empty() {
            if position_bottom {
                out.extend(forced_stats);
            } else {
                for st in forced_stats.into_iter().rev() {
                    out.insert(0, st);
                }
            }
        }

        if self
            .user_data
            .statistics
            .as_ref()
            .and_then(|s| s.enabled)
            .unwrap_or(false)
        {
            let user_stats: Vec<AioStream> = response
                .data
                .statistics
                .iter()
                .filter(|s| s.forced != Some(true))
                .map(to_stat)
                .collect();
            if position_bottom {
                out.extend(user_stats);
            } else {
                for st in user_stats.into_iter().rev() {
                    out.insert(0, st);
                }
            }
        }

        AioStreamResponse { streams: out }
    }

    fn convert_parsed_stream(
        &self,
        stream: &ParsedStream,
        formatter: &Formatter,
        index: usize,
        opts: &TransformStreamOptions,
    ) -> AioStream {
        let (name, description) = if stream.addon.format_passthrough == Some(true) {
            (
                stream
                    .original_name
                    .clone()
                    .unwrap_or_else(|| stream.addon.name.clone()),
                stream.original_description.clone().unwrap_or_default(),
            )
        } else {
            let formatted = formatter.format(stream);
            (formatted.name, formatted.description)
        };

        let binge_group = if opts.disable_autoplay {
            None
        } else {
            generate_binge_group(stream, index, &self.user_data)
        };

        let is_url_type = matches!(
            stream.stream_type.as_str(),
            "http" | "usenet" | "debrid" | "live" | "info"
        );
        let is_p2p = stream.stream_type == "p2p";
        let is_stremio_usenet = stream.stream_type == "stremio-usenet";
        let is_archive = stream.stream_type == "archive";

        let mut behavior_hints = stream.other_behavior_hints.clone().unwrap_or_default();
        behavior_hints.country_whitelist = stream.country_whitelist.clone();
        behavior_hints.not_web_ready = stream.not_web_ready;
        behavior_hints.binge_group = binge_group;
        behavior_hints.proxy_headers =
            if stream.request_headers.is_some() || stream.response_headers.is_some() {
                Some(ProxyHeaders {
                    request: stream.request_headers.clone(),
                    response: stream.response_headers.clone(),
                })
            } else {
                None
            };
        behavior_hints.video_hash = stream.video_hash.clone();
        behavior_hints.video_size = stream.size;
        behavior_hints.filename = stream.filename.clone();

        let stream_data = if opts.provide_stream_data {
            Some(StreamData {
                error: stream.error.clone(),
                proxied: stream.proxied,
                addon: Some(stream.addon.name.clone()),
                filename: stream.filename.clone(),
                folder_name: stream.folder_name.clone(),
                service: stream.service.clone(),
                parsed_file: stream.parsed_file.clone(),
                message: stream.message.clone(),
                regex_matched: stream.regex_matched.clone(),
                ranked_regexes_matched: stream.ranked_regexes_matched.clone(),
                regex_score: stream.regex_score,
                keyword_matched: stream.keyword_matched,
                stream_expression_matched: stream.stream_expression_matched.clone(),
                ranked_stream_expressions_matched: stream
                    .ranked_stream_expressions_matched
                    .clone(),
                stream_expression_score: stream.stream_expression_score,
                seadex: stream.seadex.clone(),
                size: stream.size,
                folder_size: stream.folder_size,
                stream_type: Some(stream.stream_type.clone()),
                indexer: stream.indexer.clone(),
                age: stream.age,
                nzb_url: stream.nzb_url.clone(),
                release_key: stream.release_key.clone(),
                torrent: stream.torrent.clone(),
                duration: stream.duration,
                bitrate: stream.bitrate,
                library: stream.library,
                id: Some(stream.id.clone()),
            })
        } else {
            None
        };

        Stream {
            url: if is_url_type { stream.url.clone() } else { None },
            nzb_url: if is_stremio_usenet {
                stream.nzb_url.clone()
            } else {
                None
            },
            info_url: stream.info_url.clone(),
            release_key: stream.release_key.clone(),
            id_matched: stream.id_matched,
            servers: if is_stremio_usenet {
                stream.servers.clone()
            } else {
                None
            },
            rar_urls: if is_archive {
                stream.rar_urls.clone()
            } else {
                None
            },
            zip_urls: if is_archive {
                stream.zip_urls.clone()
            } else {
                None
            },
            seven_zip_urls: if is_archive {
                stream.seven_zip_urls.clone()
            } else {
                None
            },
            tgz_urls: if is_archive {
                stream.tgz_urls.clone()
            } else {
                None
            },
            tar_urls: if is_archive {
                stream.tar_urls.clone()
            } else {
                None
            },
            yt_id: if stream.stream_type == "youtube" {
                stream.yt_id.clone()
            } else {
                None
            },
            info_hash: if is_p2p {
                stream.torrent.as_ref().and_then(|t| t.info_hash.clone())
            } else {
                None
            },
            file_idx: if is_p2p {
                stream.torrent.as_ref().and_then(|t| t.file_idx)
            } else {
                None
            },
            external_url: if stream.stream_type == "external" {
                stream.external_url.clone()
            } else {
                None
            },
            name: Some(name),
            title: None,
            description: Some(description),
            subtitles: stream.subtitles.clone(),
            sources: if is_p2p {
                stream.torrent.as_ref().and_then(|t| t.sources.clone())
            } else {
                None
            },
            behavior_hints: Some(behavior_hints),
            stream_data,
        }
    }
}

pub fn generate_binge_group(
    stream: &ParsedStream,
    index: usize,
    user_data: &UserData,
) -> Option<String> {
    let enabled = user_data
        .auto_play
        .as_ref()
        .and_then(|a| a.enabled)
        .unwrap_or(true);
    if !enabled {
        return None;
    }
    let method = user_data
        .auto_play
        .as_ref()
        .and_then(|a| a.method.as_deref())
        .unwrap_or("matchingFile");

    let mut group = GLOBAL_CONFIG.addon_id.clone();
    match method {
        "matchingIndex" => {
            group.push('|');
            group.push_str(&index.to_string());
        }
        "firstFile" => {}
        _ => {
            let attrs: Vec<String> = user_data
                .auto_play
                .as_ref()
                .and_then(|a| a.attributes.clone())
                .unwrap_or_else(|| {
                    DEFAULT_AUTO_PLAY_ATTRIBUTES
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect()
                });
            let pf = stream.parsed_file.as_ref();
            for attr in attrs {
                let val: Option<String> = match attr.as_str() {
                    "service" => Some(
                        stream
                            .service
                            .as_ref()
                            .map(|s| s.id.clone())
                            .unwrap_or_else(|| "no service".to_string()),
                    ),
                    "cached" => stream
                        .service
                        .as_ref()
                        .map(|s| if s.cached { "cached" } else { "uncached" }.to_string()),
                    "type" => Some(stream.stream_type.clone()),
                    "proxied" => stream.proxied.map(|b| b.to_string()),
                    "addon" => Some(stream.addon.name.clone()),
                    "infoHash" => stream.torrent.as_ref().and_then(|t| t.info_hash.clone()),
                    "resolution" => pf.and_then(|p| p.resolution.clone()),
                    "quality" => pf.and_then(|p| p.quality.clone()),
                    "encode" => pf.and_then(|p| p.encode.clone()),
                    "releaseGroup" => pf.and_then(|p| p.release_group.clone()),
                    "languages" => pf
                        .filter(|p| !p.languages.is_empty())
                        .map(|p| p.languages.join(",")),
                    "visualTags" => pf
                        .filter(|p| !p.visual_tags.is_empty())
                        .map(|p| p.visual_tags.join(",")),
                    "audioTags" => pf
                        .filter(|p| !p.audio_tags.is_empty())
                        .map(|p| p.audio_tags.join(",")),
                    _ => None,
                };
                if let Some(v) = val {
                    group.push('|');
                    group.push_str(&v);
                }
            }
        }
    }
    Some(group)
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChillLinkManifest {
    pub id: String,
    pub name: String,
    pub version: String,
    pub description: String,
    pub supported_endpoints: Vec<&'static str>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChillLinkStream {
    pub id: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub addon: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChillLinkStreamsResponse {
    pub streams: Vec<ChillLinkStream>,
}

pub fn transform_chill_link_streams(streams: &[ParsedStream]) -> ChillLinkStreamsResponse {
    let items = streams
        .iter()
        .filter(|s| s.url.is_some())
        .map(|s| ChillLinkStream {
            id: s.id.clone(),
            title: s
                .filename
                .clone()
                .or_else(|| s.original_description.clone())
                .unwrap_or_else(|| s.addon.name.clone()),
            url: s.url.clone(),
            size: s.size,
            addon: Some(s.addon.display_name()),
        })
        .collect();
    ChillLinkStreamsResponse { streams: items }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchApiStream {
    pub info_hash: Option<String>,
    pub url: Option<String>,
    pub seeders: Option<u32>,
    pub age: Option<f64>,
    pub sources: Option<Vec<String>>,
    pub filename: Option<String>,
    pub size: Option<u64>,
    pub indexer: Option<String>,
    pub duration: Option<u64>,
    pub bitrate: Option<u64>,
    pub addon: String,
    #[serde(rename = "type")]
    pub stream_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parsed_file: Option<crate::models::ParsedFile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<crate::models::StreamServiceInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub folder_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seadex: Option<crate::models::SeadexInfo>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchApiResponse {
    pub results: Vec<SearchApiStream>,
    pub filtered: usize,
    pub errors: Vec<AioStreamsError>,
}

pub fn transform_search_api_streams(
    response: &AioStreamsResponse<StreamsDataPayload>,
    filtered_count: usize,
) -> SearchApiResponse {
    let results = response
        .data
        .streams
        .iter()
        .map(|s| SearchApiStream {
            info_hash: s.torrent.as_ref().and_then(|t| t.info_hash.clone()),
            url: s.url.clone(),
            seeders: s.torrent.as_ref().and_then(|t| t.seeders),
            age: s.age,
            sources: s.torrent.as_ref().and_then(|t| t.sources.clone()),
            filename: s.filename.clone(),
            size: s.size,
            indexer: s.indexer.clone(),
            duration: s.duration,
            bitrate: s.bitrate,
            addon: s.addon.display_name(),
            stream_type: s.stream_type.clone(),
            parsed_file: s.parsed_file.clone(),
            service: s.service.clone(),
            folder_size: s.folder_size,
            seadex: s.seadex.clone(),
        })
        .collect();
    SearchApiResponse {
        results,
        filtered: filtered_count,
        errors: response.errors.clone(),
    }
}

pub fn build_nab_caps_xml(is_newznab: bool) -> String {
    let title = if is_newznab {
        "AIOStreams Newznab"
    } else {
        "AIOStreams Torznab"
    };
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<caps>
  <server version="1.0" title="{title}" />
  <limits max="200" default="100" />
  <searching>
    <search available="yes" supportedParams="q" />
    <tv-search available="yes" supportedParams="q,imdbid,season,ep" />
    <movie-search available="yes" supportedParams="q,imdbid" />
  </searching>
  <categories>
    <category id="2000" name="Movies" />
    <category id="5000" name="TV" />
    <category id="5070" name="Anime" />
  </categories>
</caps>"#
    )
}

pub fn build_nab_search_xml(
    streams: &[ParsedStream],
    is_newznab: bool,
    base_url: &str,
) -> String {
    let ns_prefix = if is_newznab { "newznab" } else { "torznab" };
    let ns_uri = if is_newznab {
        "http://www.newznab.com/DTD/2010/feeds/attributes/"
    } else {
        "http://torznab.com/schemas/2015/feed"
    };
    let title = if is_newznab {
        "AIOStreams Newznab Feed"
    } else {
        "AIOStreams Torznab Feed"
    };

    let mut items_xml = String::new();
    for s in streams {
        let info_hash = s.torrent.as_ref().and_then(|t| t.info_hash.as_deref());
        let link = if is_newznab {
            s.nzb_url.as_deref().or(s.url.as_deref()).unwrap_or("")
        } else {
            s.url.as_deref().unwrap_or("")
        };
        if !is_newznab && info_hash.is_none() && link.is_empty() {
            continue;
        }
        if is_newznab && link.is_empty() {
            continue;
        }

        let item_title = xml_escape(
            s.filename
                .as_deref()
                .or(s.original_description.as_deref())
                .unwrap_or("Stream"),
        );
        let size = s.size.unwrap_or(0);
        let guid = xml_escape(&s.id);
        let enc_url = if !link.is_empty() {
            xml_escape(link)
        } else if let Some(hash) = info_hash {
            xml_escape(&format!("magnet:?xt=urn:btih:{hash}"))
        } else {
            String::new()
        };

        let mut attrs = format!(
            r#"<{ns_prefix}:attr name="size" value="{size}" />"#
        );
        if !is_newznab {
            if let Some(hash) = info_hash {
                attrs.push_str(&format!(
                    r#"<{ns_prefix}:attr name="infohash" value="{}" /><{ns_prefix}:attr name="magneturl" value="{}" />"#,
                    xml_escape(hash),
                    xml_escape(&format!("magnet:?xt=urn:btih:{hash}"))
                ));
            }
            if let Some(seeders) = s.torrent.as_ref().and_then(|t| t.seeders) {
                attrs.push_str(&format!(
                    r#"<{ns_prefix}:attr name="seeders" value="{seeders}" />"#
                ));
            }
        }

        let mime = if is_newznab {
            "application/x-nzb"
        } else {
            "application/x-bittorrent"
        };

        items_xml.push_str(&format!(
            r#"
    <item>
      <title>{item_title}</title>
      <guid>{guid}</guid>
      <link>{enc_url}</link>
      <size>{size}</size>
      <enclosure url="{enc_url}" length="{size}" type="{mime}" />
      {attrs}
    </item>"#
        ));
    }

    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom" xmlns:{ns_prefix}="{ns_uri}">
  <channel>
    <title>{title}</title>
    <link>{}</link>
    <description>{title}</description>{items_xml}
  </channel>
</rss>"#,
        xml_escape(base_url)
    )
}

fn xml_escape(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
