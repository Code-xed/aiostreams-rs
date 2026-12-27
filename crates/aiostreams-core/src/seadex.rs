use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;

use crate::cache::BoundedCache;
use crate::models::{ParsedStream, SeadexInfo};

static SEADEX_CACHE: Lazy<BoundedCache<String, HashMap<String, Vec<SeaDexTorrent>>>> =
    Lazy::new(|| BoundedCache::new(2));

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SeaDexTorrent {
    pub info_hash: String,
    pub release_group: Option<String>,
    pub tracker: Option<String>,
    pub dual_audio: Option<bool>,
    pub is_best: bool,
    pub size: u64,
}

pub struct SeaDexDataset;

impl SeaDexDataset {
    pub async fn get_by_anilist_id(
        http: &reqwest::Client,
        anilist_id: u64,
    ) -> Vec<SeaDexTorrent> {
        if let Some(map) = SEADEX_CACHE.get(&"dataset".to_string()) {
            return map.get(&anilist_id.to_string()).cloned().unwrap_or_default();
        }
        if let Some(entries) = Self::fetch_single_entry(http, anilist_id).await {
            return entries;
        }
        Vec::new()
    }

    async fn fetch_single_entry(
        http: &reqwest::Client,
        anilist_id: u64,
    ) -> Option<Vec<SeaDexTorrent>> {
        let url = format!(
            "https://releases.moe/api/collections/entries/records?filter=(alID={anilist_id})&expand=trs"
        );
        let resp = http
            .get(url)
            .timeout(Duration::from_secs(6))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let json: Value = resp.json().await.ok()?;
        let items = json.get("items")?.as_array()?;
        let mut out = Vec::new();
        for item in items {
            if let Some(trs) = item
                .get("expand")
                .and_then(|e| e.get("trs"))
                .and_then(|t| t.as_array())
            {
                for tr in trs {
                    let hash = tr
                        .get("infoHash")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_lowercase();
                    let size = tr
                        .get("files")
                        .and_then(|f| f.as_array())
                        .map(|files| {
                            files
                                .iter()
                                .filter_map(|x| x.get("length").and_then(|l| l.as_u64()))
                                .sum()
                        })
                        .unwrap_or(0);
                    out.push(SeaDexTorrent {
                        info_hash: hash,
                        release_group: tr
                            .get("releaseGroup")
                            .and_then(|v| v.as_str())
                            .map(String::from),
                        tracker: tr
                            .get("tracker")
                            .and_then(|v| v.as_str())
                            .map(String::from),
                        dual_audio: tr.get("dualAudio").and_then(|v| v.as_bool()),
                        is_best: tr.get("isBest").and_then(|v| v.as_bool()).unwrap_or(false),
                        size,
                    });
                }
            }
        }
        Some(out)
    }

    pub fn tag_streams(streams: &mut [ParsedStream], seadex_torrents: &[SeaDexTorrent]) {
        if seadex_torrents.is_empty() {
            return;
        }
        for stream in streams.iter_mut() {
            let stream_hash = stream
                .torrent
                .as_ref()
                .and_then(|t| t.info_hash.as_deref())
                .map(|h| h.to_lowercase());
            let stream_group = stream
                .parsed_file
                .as_ref()
                .and_then(|p| p.release_group.as_deref())
                .map(|g| g.to_lowercase());

            if let Some(ref sh) = stream_hash {
                if let Some(hit) = seadex_torrents
                    .iter()
                    .find(|t| !t.info_hash.is_empty() && t.info_hash == *sh)
                {
                    stream.seadex = Some(SeadexInfo {
                        is_best: hit.is_best,
                        is_seadex: true,
                        method: Some("hash".to_string()),
                    });
                    continue;
                }
            }
            if let Some(ref sg) = stream_group {
                if let Some(hit) = seadex_torrents.iter().find(|t| {
                    t.release_group
                        .as_deref()
                        .map(|g| g.to_lowercase() == *sg)
                        .unwrap_or(false)
                }) {
                    stream.seadex = Some(SeadexInfo {
                        is_best: hit.is_best,
                        is_seadex: true,
                        method: Some("group".to_string()),
                    });
                }
            }
        }
    }
}
