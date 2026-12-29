use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;

use crate::models::{Preset, UserData};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackerSink {
    pub preset_id: String,
    pub addon: String,
    pub label: String,
    pub access_token: Option<String>,
    pub client_id: Option<String>,
    pub refresh_token: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrobbleAction {
    Start,
    Pause,
    Stop,
}

#[derive(Debug, Clone)]
pub struct ScrobbleMedia {
    pub imdb_id: Option<String>,
    pub tmdb_id: Option<u64>,
    pub anilist_id: Option<u64>,
    pub mal_id: Option<u64>,
    pub is_episode: bool,
    pub season: Option<i64>,
    pub episode: Option<i64>,
    pub title: String,
    pub progress_pct: f64,
}

fn preset_option_str(p: &Preset, keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Some(v) = p
            .options
            .get(*k)
            .and_then(|x| x.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(v.to_string());
        }
    }
    None
}

pub fn tracker_sinks_for_user(user_data: &UserData) -> Vec<TrackerSink> {
    let mut sinks = Vec::new();
    for p in user_data.presets.as_deref().unwrap_or(&[]) {
        if !p.enabled {
            continue;
        }
        let t = p.preset_type.to_ascii_lowercase();
        if !matches!(t.as_str(), "trakt" | "anilist" | "simkl" | "mdblist") {
            continue;
        }
        let tok = preset_option_str(
            p,
            &[
                "accessToken",
                "traktAccessToken",
                "anilistToken",
                "simklToken",
                "apiKey",
                "token",
            ],
        );
        let client_id = preset_option_str(p, &["clientId", "traktClientId", "simklClientId"]);
        let refresh = preset_option_str(p, &["refreshToken"]);
        let label = p
            .options
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or(&p.preset_type)
            .to_string();
        sinks.push(TrackerSink {
            preset_id: p.instance_id.clone(),
            addon: t,
            label,
            access_token: tok,
            client_id,
            refresh_token: refresh,
        });
    }
    sinks
}

fn external_ids_map(media: &ScrobbleMedia) -> Option<serde_json::Map<String, Value>> {
    let mut ids = serde_json::Map::new();
    if let Some(ref imdb) = media.imdb_id {
        ids.insert("imdb".to_string(), json!(imdb));
    }
    if let Some(tmdb) = media.tmdb_id {
        ids.insert("tmdb".to_string(), json!(tmdb));
    }
    if ids.is_empty() {
        None
    } else {
        Some(ids)
    }
}

pub async fn dispatch_scrobble(
    http: &Client,
    sinks: &[TrackerSink],
    action: ScrobbleAction,
    media: &ScrobbleMedia,
) {
    let pct = media.progress_pct.clamp(0.0, 100.0);
    for sink in sinks {
        let Some(ref token) = sink.access_token else {
            continue;
        };
        match sink.addon.as_str() {
            "trakt" => {
                let endpoint = match action {
                    ScrobbleAction::Start => "https://api.trakt.tv/scrobble/start",
                    ScrobbleAction::Pause => "https://api.trakt.tv/scrobble/pause",
                    ScrobbleAction::Stop => "https://api.trakt.tv/scrobble/stop",
                };
                let client_id = sink.client_id.as_deref().unwrap_or("");
                let Some(ids) = external_ids_map(media) else {
                    continue;
                };
                let body = if media.is_episode {
                    json!({
                        "show": { "ids": ids },
                        "episode": {
                            "season": media.season.unwrap_or(1),
                            "number": media.episode.unwrap_or(1),
                        },
                        "progress": pct,
                    })
                } else {
                    json!({
                        "movie": { "ids": ids },
                        "progress": pct,
                    })
                };
                let _ = http
                    .post(endpoint)
                    .bearer_auth(token)
                    .header("trakt-api-version", "2")
                    .header("trakt-api-key", client_id)
                    .json(&body)
                    .timeout(Duration::from_secs(6))
                    .send()
                    .await;
            }
            "simkl" => {
                let endpoint = match action {
                    ScrobbleAction::Start => "https://api.simkl.com/sync/scrobble/start",
                    ScrobbleAction::Pause => "https://api.simkl.com/sync/scrobble/pause",
                    ScrobbleAction::Stop => "https://api.simkl.com/sync/scrobble/stop",
                };
                let Some(ids) = external_ids_map(media) else {
                    continue;
                };
                let body = if media.is_episode {
                    json!({
                        "show": { "ids": ids },
                        "episode": {
                            "season": media.season.unwrap_or(1),
                            "number": media.episode.unwrap_or(1),
                        },
                        "progress": pct,
                    })
                } else {
                    json!({
                        "movie": { "ids": ids },
                        "progress": pct,
                    })
                };
                let mut req = http
                    .post(endpoint)
                    .bearer_auth(token)
                    .json(&body)
                    .timeout(Duration::from_secs(6));
                if let Some(ref cid) = sink.client_id {
                    req = req.header("simkl-api-key", cid);
                }
                let _ = req.send().await;
            }
            "anilist" => {
                if action != ScrobbleAction::Stop && pct < 80.0 {
                    continue;
                }
                let Some(aid) = media.anilist_id else {
                    continue;
                };
                let ep = media.episode.unwrap_or(1);
                let query = "mutation($mediaId: Int, $progress: Int, $status: MediaListStatus) { SaveMediaListEntry(mediaId: $mediaId, progress: $progress, status: $status) { id progress status } }";
                let status = if pct >= 90.0 { "COMPLETED" } else { "CURRENT" };
                let _ = http
                    .post("https://graphql.anilist.co")
                    .bearer_auth(token)
                    .json(&json!({
                        "query": query,
                        "variables": { "mediaId": aid, "progress": ep, "status": status }
                    }))
                    .timeout(Duration::from_secs(6))
                    .send()
                    .await;
            }
            _ => {}
        }
    }
}

pub async fn dispatch_watched(
    http: &Client,
    sinks: &[TrackerSink],
    media: &ScrobbleMedia,
    watched: bool,
) {
    for sink in sinks {
        let Some(ref token) = sink.access_token else {
            continue;
        };
        if sink.addon == "trakt" {
            let url = if watched {
                "https://api.trakt.tv/sync/history"
            } else {
                "https://api.trakt.tv/sync/history/remove"
            };
            let Some(ids) = external_ids_map(media) else {
                continue;
            };
            let body = if media.is_episode {
                json!({ "shows": [{ "ids": ids, "seasons": [{ "number": media.season.unwrap_or(1), "episodes": [{ "number": media.episode.unwrap_or(1) }] }] }] })
            } else {
                json!({ "movies": [{ "ids": ids }] })
            };
            let client_id = sink.client_id.as_deref().unwrap_or("");
            let _ = http
                .post(url)
                .bearer_auth(token)
                .header("trakt-api-version", "2")
                .header("trakt-api-key", client_id)
                .json(&body)
                .timeout(Duration::from_secs(6))
                .send()
                .await;
        }
    }
}

pub async fn dispatch_rating(
    http: &Client,
    sinks: &[TrackerSink],
    media: &ScrobbleMedia,
    rating_1_to_10: u8,
) {
    for sink in sinks {
        let Some(ref token) = sink.access_token else {
            continue;
        };
        if sink.addon == "trakt" {
            let Some(ids) = external_ids_map(media) else {
                continue;
            };
            let r = rating_1_to_10.clamp(1, 10);
            let body = if media.is_episode {
                json!({ "episodes": [{ "rating": r, "ids": ids }] })
            } else {
                json!({ "movies": [{ "rating": r, "ids": ids }] })
            };
            let client_id = sink.client_id.as_deref().unwrap_or("");
            let _ = http
                .post("https://api.trakt.tv/sync/ratings")
                .bearer_auth(token)
                .header("trakt-api-version", "2")
                .header("trakt-api-key", client_id)
                .json(&body)
                .timeout(Duration::from_secs(6))
                .send()
                .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn extracts_enabled_tracker_sinks() {
        let mut opts = HashMap::new();
        opts.insert("accessToken".to_string(), json!("tok-123"));
        opts.insert("clientId".to_string(), json!("cid-999"));
        let ud = UserData {
            presets: Some(vec![Preset {
                preset_type: "trakt".to_string(),
                instance_id: "trakt-1".to_string(),
                enabled: true,
                options: opts,
                category: None,
            }]),
            ..Default::default()
        };
        let sinks = tracker_sinks_for_user(&ud);
        assert_eq!(sinks.len(), 1);
        assert_eq!(sinks[0].addon, "trakt");
        assert_eq!(sinks[0].access_token.as_deref(), Some("tok-123"));
    }
}
