use chrono::{NaiveDate, Utc};
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;
use urlencoding::encode;

use crate::cache::BoundedCache;
use crate::config::GLOBAL_CONFIG;
use crate::crypto::{IdParser, IdType, ParsedId};
use crate::models::{ExtendedMetadata, Meta};

static METADATA_CACHE: Lazy<BoundedCache<String, ExtendedMetadata>> =
    Lazy::new(|| BoundedCache::new(4000));
static CINEMETA_CACHE: Lazy<BoundedCache<String, Meta>> = Lazy::new(|| BoundedCache::new(4000));
static ANIME_LIST_CACHE: Lazy<BoundedCache<String, Vec<AnimeListEntry>>> =
    Lazy::new(|| BoundedCache::new(4));

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnimeListEntry {
    #[serde(default, alias = "livechart_id")]
    pub livechart_id: Option<u64>,
    #[serde(default, alias = "thetvdb_id")]
    pub thetvdb_id: Option<u64>,
    #[serde(default, alias = "anime-planet_id")]
    pub anime_planet_id: Option<String>,
    #[serde(default, alias = "imdb_id")]
    pub imdb_id: Option<String>,
    #[serde(default, alias = "anisearch_id")]
    pub anisearch_id: Option<u64>,
    #[serde(default, alias = "themoviedb_id")]
    pub themoviedb_id: Option<u64>,
    #[serde(default, alias = "anidb_id")]
    pub anidb_id: Option<u64>,
    #[serde(default, alias = "kitsu_id")]
    pub kitsu_id: Option<u64>,
    #[serde(default, alias = "mal_id")]
    pub mal_id: Option<u64>,
    #[serde(default, alias = "anilist_id")]
    pub anilist_id: Option<u64>,
    #[serde(default, alias = "notify.moe_id")]
    pub notify_moe_id: Option<String>,
    #[serde(default, rename = "type")]
    pub media_type: Option<String>,
}

pub struct MetadataService {
    http: reqwest::Client,
    tmdb_api_key: Option<String>,
    tmdb_access_token: Option<String>,
}

impl MetadataService {
    pub fn new(
        http: reqwest::Client,
        tmdb_api_key: Option<String>,
        tmdb_access_token: Option<String>,
    ) -> Self {
        Self {
            http,
            tmdb_api_key: tmdb_api_key.or_else(|| GLOBAL_CONFIG.tmdb_api_key.clone()),
            tmdb_access_token: tmdb_access_token
                .or_else(|| GLOBAL_CONFIG.tmdb_access_token.clone()),
        }
    }

    pub async fn get_metadata(&self, id: &str, media_type: &str) -> ExtendedMetadata {
        let cache_key = format!("{media_type}:{id}");
        if let Some(cached) = METADATA_CACHE.get(&cache_key) {
            return cached;
        }

        let parsed = IdParser::parse(id, media_type);
        let mut meta = ExtendedMetadata::default();
        let mut titles: Vec<String> = Vec::new();

        // 1. Anime cross-ID resolution if applicable.
        let mut imdb_id = parsed
            .as_ref()
            .filter(|p| p.id_type == IdType::ImdbId)
            .map(|p| p.value.clone());
        let mut tmdb_id = parsed
            .as_ref()
            .filter(|p| p.id_type == IdType::ThemoviedbId)
            .and_then(|p| p.value.parse::<u64>().ok());

        if let Some(ref p) = parsed {
            if let Some(entry) = self.lookup_anime_entry(p.id_type, &p.value).await {
                if imdb_id.is_none() {
                    imdb_id = entry.imdb_id;
                }
                if tmdb_id.is_none() {
                    tmdb_id = entry.themoviedb_id;
                }
                meta.anilist_id = entry.anilist_id;
                meta.mal_id = entry.mal_id;
            }
            if p.id_type == IdType::AnilistId {
                meta.anilist_id = p.value.parse().ok();
            } else if p.id_type == IdType::MalId {
                meta.mal_id = p.value.parse().ok();
            }
        }

        // 2. Fetch Cinemeta & IMDb suggestion when IMDb ID is known.
        if let Some(ref tt) = imdb_id {
            let cm_type = if media_type == "movie" { "movie" } else { "series" };
            if let Some(cm) = self.fetch_cinemeta(cm_type, tt).await {
                if let Some(ref name) = cm.name {
                    meta.title.get_or_insert_with(|| name.clone());
                    push_unique(&mut titles, name);
                }
                if let Some(ref genres) = cm.genres {
                    meta.genres = Some(genres.clone());
                }
                if let Some(ref rt) = cm.runtime {
                    if let Some(mins) = parse_runtime_minutes(rt) {
                        meta.runtime = Some(mins);
                    }
                }
                if let Some(ref rel) = cm.release_info {
                    let rel_str = match rel {
                        Value::String(s) => s.clone(),
                        Value::Number(n) => n.to_string(),
                        _ => String::new(),
                    };
                    let mut parts = rel_str.split(['-', '—']);
                    if let Some(start_y) = parts.next().and_then(|s| s.trim().parse::<i32>().ok()) {
                        meta.year = Some(start_y);
                    }
                    if let Some(end_y) = parts.next().and_then(|s| s.trim().parse::<i32>().ok()) {
                        meta.year_end = Some(end_y);
                    }
                }
                if let Some(ref videos) = cm.videos {
                    let max_season = videos.iter().filter_map(|v| v.season).max();
                    meta.latest_season = max_season;
                    if let (Some(req_s), Some(req_e)) = (
                        parsed
                            .as_ref()
                            .and_then(|p| p.season.as_deref())
                            .and_then(|s| s.parse::<u32>().ok()),
                        parsed
                            .as_ref()
                            .and_then(|p| p.episode.as_deref())
                            .and_then(|e| e.parse::<u32>().ok()),
                    ) {
                        if let Some(ep_video) = videos
                            .iter()
                            .find(|v| v.season == Some(req_s) && v.episode == Some(req_e))
                        {
                            if let Some(ep_title) =
                                ep_video.title.as_ref().or(ep_video.name.as_ref())
                            {
                                meta.episode_titles = Some(vec![ep_title.clone()]);
                            }
                            if let Some(ref released) = ep_video.released {
                                if let Some(days) = days_since_iso(released) {
                                    meta.days_since_release = Some(days);
                                    meta.release_date = Some(released.clone());
                                }
                            }
                        }
                    }
                }
            }

            if meta.title.is_none() || meta.year.is_none() {
                if let Some((imdb_title, imdb_year)) = self.fetch_imdb_suggestion(tt).await {
                    meta.title.get_or_insert(imdb_title.clone());
                    push_unique(&mut titles, &imdb_title);
                    if meta.year.is_none() {
                        meta.year = imdb_year;
                    }
                }
            }
        }

        // 3. Kitsu metadata if Kitsu ID is provided.
        if let Some(ref p) = parsed {
            if p.id_type == IdType::KitsuId {
                if let Some((kt_titles, kt_year, kt_runtime)) =
                    self.fetch_kitsu(&p.value).await
                {
                    for t in kt_titles {
                        meta.title.get_or_insert_with(|| t.clone());
                        push_unique(&mut titles, &t);
                    }
                    if meta.year.is_none() {
                        meta.year = kt_year;
                    }
                    if meta.runtime.is_none() {
                        meta.runtime = kt_runtime;
                    }
                }
            }
        }

        // 4. TMDB enrichment (release dates, alternative titles, runtime, original language).
        if self.tmdb_access_token.is_some() || self.tmdb_api_key.is_some() {
            let resolved_tmdb_id = match tmdb_id {
                Some(tid) => Some(tid),
                None => match imdb_id.as_deref() {
                    Some(tt) => self.find_tmdb_by_imdb(tt, media_type).await,
                    None => None,
                },
            };
            if let Some(tid) = resolved_tmdb_id {
                self.enrich_from_tmdb(tid, media_type, parsed.as_ref(), &mut meta, &mut titles)
                    .await;
            }
        }

        if !titles.is_empty() {
            meta.titles = Some(titles);
        }

        METADATA_CACHE.set(cache_key, meta.clone(), 3600);
        meta
    }

    pub async fn lookup_anime_entry(
        &self,
        id_type: IdType,
        value: &str,
    ) -> Option<AnimeListEntry> {
        let list = self.load_anime_list().await?;
        let num = value.parse::<u64>().ok();
        list.into_iter().find(|entry| match id_type {
            IdType::ImdbId => entry.imdb_id.as_deref() == Some(value),
            IdType::MalId => num.is_some() && entry.mal_id == num,
            IdType::AnilistId => num.is_some() && entry.anilist_id == num,
            IdType::KitsuId => num.is_some() && entry.kitsu_id == num,
            IdType::AnidbId => num.is_some() && entry.anidb_id == num,
            IdType::ThetvdbId => num.is_some() && entry.thetvdb_id == num,
            IdType::ThemoviedbId => num.is_some() && entry.themoviedb_id == num,
            IdType::AnimePlanetId => entry.anime_planet_id.as_deref() == Some(value),
            IdType::NotifyMoeId => entry.notify_moe_id.as_deref() == Some(value),
            _ => false,
        })
    }

    async fn load_anime_list(&self) -> Option<Vec<AnimeListEntry>> {
        if let Some(cached) = ANIME_LIST_CACHE.get(&"fribb".to_string()) {
            return Some(cached);
        }
        let resp = self
            .http
            .get("https://raw.githubusercontent.com/Fribb/anime-lists/master/anime-list-mini.json")
            .timeout(Duration::from_secs(12))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let entries: Vec<AnimeListEntry> = resp.json().await.ok()?;
        ANIME_LIST_CACHE.set("fribb".to_string(), entries.clone(), 86_400);
        Some(entries)
    }

    async fn fetch_cinemeta(&self, media_type: &str, imdb_id: &str) -> Option<Meta> {
        let key = format!("{media_type}:{imdb_id}");
        if let Some(cached) = CINEMETA_CACHE.get(&key) {
            return Some(cached);
        }
        let url = format!(
            "https://v3-cinemeta.strem.io/meta/{}/{}.json",
            encode(media_type),
            encode(imdb_id)
        );
        let resp = self
            .http
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let json: Value = resp.json().await.ok()?;
        let meta: Meta = serde_json::from_value(json.get("meta")?.clone()).ok()?;
        CINEMETA_CACHE.set(key, meta.clone(), 86_400);
        Some(meta)
    }

    async fn fetch_imdb_suggestion(&self, imdb_id: &str) -> Option<(String, Option<i32>)> {
        let url = format!("https://v3.sg.media-imdb.com/suggestion/a/{imdb_id}.json");
        let resp = self
            .http
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .ok()?;
        let json: Value = resp.json().await.ok()?;
        let arr = json.get("d")?.as_array()?;
        let item = arr
            .iter()
            .find(|x| x.get("id").and_then(|v| v.as_str()) == Some(imdb_id))?;
        let title = item.get("l")?.as_str()?.to_string();
        let year = item.get("y").and_then(|v| v.as_i64()).map(|n| n as i32);
        Some((title, year))
    }

    async fn fetch_kitsu(&self, kitsu_id: &str) -> Option<(Vec<String>, Option<i32>, Option<u32>)> {
        let url = format!("https://kitsu.io/api/edge/anime/{kitsu_id}");
        let resp = self
            .http
            .get(url)
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .ok()?;
        let json: Value = resp.json().await.ok()?;
        let attrs = json.get("data")?.get("attributes")?;
        let mut titles = Vec::new();
        if let Some(t) = attrs.get("canonicalTitle").and_then(|v| v.as_str()) {
            push_unique(&mut titles, t);
        }
        if let Some(map) = attrs.get("titles").and_then(|v| v.as_object()) {
            for v in map.values() {
                if let Some(s) = v.as_str() {
                    push_unique(&mut titles, s);
                }
            }
        }
        let year = attrs
            .get("startDate")
            .and_then(|v| v.as_str())
            .and_then(|d| d.get(0..4))
            .and_then(|y| y.parse::<i32>().ok());
        let runtime = attrs
            .get("episodeLength")
            .and_then(|v| v.as_u64())
            .map(|n| n as u32);
        Some((titles, year, runtime))
    }

    async fn tmdb_get(&self, path: &str, extra_params: &[(&str, &str)]) -> Option<Value> {
        let mut url = format!("https://api.themoviedb.org/3{path}");
        let mut params: Vec<String> = extra_params
            .iter()
            .map(|(k, v)| format!("{k}={}", encode(v)))
            .collect();
        if self.tmdb_access_token.is_none() {
            if let Some(ref key) = self.tmdb_api_key {
                params.push(format!("api_key={}", encode(key)));
            }
        }
        if !params.is_empty() {
            url.push('?');
            url.push_str(&params.join("&"));
        }
        let mut req = self.http.get(&url).timeout(Duration::from_secs(6));
        if let Some(ref tok) = self.tmdb_access_token {
            req = req.bearer_auth(tok);
        }
        let resp = req.send().await.ok()?;
        if !resp.status().is_success() {
            return None;
        }
        resp.json().await.ok()
    }

    async fn find_tmdb_by_imdb(&self, imdb_id: &str, media_type: &str) -> Option<u64> {
        let json = self
            .tmdb_get(&format!("/find/{imdb_id}"), &[("external_source", "imdb_id")])
            .await?;
        let key = if media_type == "movie" {
            "movie_results"
        } else {
            "tv_results"
        };
        json.get(key)?
            .as_array()?
            .first()?
            .get("id")?
            .as_u64()
    }

    async fn enrich_from_tmdb(
        &self,
        tmdb_id: u64,
        media_type: &str,
        parsed: Option<&ParsedId>,
        meta: &mut ExtendedMetadata,
        titles: &mut Vec<String>,
    ) {
        let endpoint = if media_type == "movie" {
            format!("/movie/{tmdb_id}")
        } else {
            format!("/tv/{tmdb_id}")
        };
        let append = if media_type == "movie" {
            "alternative_titles,release_dates"
        } else {
            "alternative_titles"
        };
        let Some(json) = self
            .tmdb_get(&endpoint, &[("append_to_response", append)])
            .await
        else {
            return;
        };

        for field in ["title", "original_title", "name", "original_name"] {
            if let Some(t) = json.get(field).and_then(|v| v.as_str()) {
                meta.title.get_or_insert_with(|| t.to_string());
                push_unique(titles, t);
            }
        }
        if let Some(alt) = json
            .get("alternative_titles")
            .and_then(|a| a.get("titles").or_else(|| a.get("results")))
            .and_then(|a| a.as_array())
        {
            for item in alt {
                if let Some(t) = item.get("title").and_then(|v| v.as_str()) {
                    push_unique(titles, t);
                }
            }
        }
        if meta.original_language.is_none() {
            meta.original_language = json
                .get("original_language")
                .and_then(|v| v.as_str())
                .map(String::from);
        }
        if meta.runtime.is_none() {
            meta.runtime = json
                .get("runtime")
                .and_then(|v| v.as_u64())
                .map(|n| n as u32)
                .or_else(|| {
                    json.get("episode_run_time")
                        .and_then(|a| a.as_array())
                        .and_then(|a| a.first())
                        .and_then(|v| v.as_u64())
                        .map(|n| n as u32)
                });
        }
        if let Some(date_str) = json
            .get("release_date")
            .or_else(|| json.get("first_air_date"))
            .and_then(|v| v.as_str())
        {
            if meta.year.is_none() {
                meta.year = date_str.get(0..4).and_then(|y| y.parse().ok());
            }
            if meta.release_date.is_none() {
                meta.release_date = Some(date_str.to_string());
                meta.days_since_release = days_since_iso(date_str);
            }
        }

        // Check TMDB movie digital release date (type 4 = Digital, 5 = Physical).
        if media_type == "movie" {
            if let Some(results) = json
                .get("release_dates")
                .and_then(|r| r.get("results"))
                .and_then(|r| r.as_array())
            {
                let mut earliest_digital: Option<NaiveDate> = None;
                for country in results {
                    if let Some(dates) = country.get("release_dates").and_then(|d| d.as_array()) {
                        for d in dates {
                            let r_type = d.get("type").and_then(|v| v.as_u64()).unwrap_or(0);
                            if r_type == 4 || r_type == 5 {
                                if let Some(iso) = d.get("release_date").and_then(|v| v.as_str()) {
                                    if let Some(nd) = parse_iso_date(iso) {
                                        earliest_digital = Some(match earliest_digital {
                                            Some(cur) => cur.min(nd),
                                            None => nd,
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
                if let Some(dig) = earliest_digital {
                    meta.release_date = Some(dig.format("%Y-%m-%d").to_string());
                    meta.days_since_release = Some((Utc::now().date_naive() - dig).num_days());
                }
            }
        } else if let (Some(s), Some(e)) = (
            parsed
                .and_then(|p| p.season.as_deref())
                .and_then(|x| x.parse::<u32>().ok()),
            parsed
                .and_then(|p| p.episode.as_deref())
                .and_then(|x| x.parse::<u32>().ok()),
        ) {
            if let Some(ep) = self
                .tmdb_get(&format!("/tv/{tmdb_id}/season/{s}/episode/{e}"), &[])
                .await
            {
                if let Some(name) = ep.get("name").and_then(|v| v.as_str()) {
                    meta.episode_titles = Some(vec![name.to_string()]);
                }
                if let Some(air) = ep.get("air_date").and_then(|v| v.as_str()) {
                    meta.release_date = Some(air.to_string());
                    meta.days_since_release = days_since_iso(air);
                }
            }
        }
    }
}

pub fn build_search_queries(meta: &ExtendedMetadata, parsed: Option<&ParsedId>, media_type: &str) -> Vec<String> {
    let mut queries = Vec::new();
    let base_titles: Vec<String> = meta
        .titles
        .clone()
        .unwrap_or_else(|| meta.title.clone().into_iter().collect());

    for title in base_titles.into_iter().take(2) {
        if media_type == "movie" {
            if let Some(y) = meta.year {
                push_unique(&mut queries, &format!("{title} {y}"));
            } else {
                push_unique(&mut queries, &title);
            }
        } else if let (Some(s), Some(e)) = (
            parsed.and_then(|p| p.season.as_deref()).and_then(|x| x.parse::<u32>().ok()),
            parsed.and_then(|p| p.episode.as_deref()).and_then(|x| x.parse::<u32>().ok()),
        ) {
            push_unique(&mut queries, &format!("{title} S{s:02}E{e:02}"));
            push_unique(&mut queries, &format!("{title} S{s:02}"));
        } else if let Some(e) = parsed.and_then(|p| p.episode.as_deref()).and_then(|x| x.parse::<u32>().ok()) {
            push_unique(&mut queries, &format!("{title} {e:02}"));
        } else {
            push_unique(&mut queries, &title);
        }
    }
    queries
}

fn push_unique(list: &mut Vec<String>, item: &str) {
    let trimmed = item.trim();
    if !trimmed.is_empty() && !list.iter().any(|x| x.eq_ignore_ascii_case(trimmed)) {
        list.push(trimmed.to_string());
    }
}

fn parse_runtime_minutes(val: &Value) -> Option<u32> {
    match val {
        Value::Number(n) => n.as_u64().map(|x| x as u32),
        Value::String(s) => s
            .split_whitespace()
            .next()
            .and_then(|num| num.parse::<u32>().ok()),
        _ => None,
    }
}

fn parse_iso_date(s: &str) -> Option<NaiveDate> {
    let date_part = s.get(0..10)?;
    NaiveDate::parse_from_str(date_part, "%Y-%m-%d").ok()
}

fn days_since_iso(s: &str) -> Option<i64> {
    let d = parse_iso_date(s)?;
    Some((Utc::now().date_naive() - d).num_days())
}

pub fn anime_entry_to_json_map(entry: &AnimeListEntry) -> HashMap<String, Value> {
    serde_json::to_value(entry)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .map(|m| m.into_iter().collect())
        .unwrap_or_default()
}
