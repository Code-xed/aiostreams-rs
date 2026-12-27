use async_trait::async_trait;
use std::collections::HashMap;
use urlencoding::encode;

use crate::crypto::{IdParser, IdType};
use crate::error::{ApiError, ErrorCode};
use crate::models::{Meta, MetaPreview, UserData};

#[async_trait]
pub trait PosterService: Send + Sync {
    fn service_name(&self) -> &'static str;
    fn get_poster_url(&self, media_type: &str, id: &str) -> Option<String>;
    async fn validate_api_key(&self, http: &reqwest::Client) -> Result<bool, ApiError>;
}

pub struct RpdbPosterService {
    api_key: String,
}

impl RpdbPosterService {
    pub fn new(api_key: String) -> Self {
        Self { api_key }
    }
}

#[async_trait]
impl PosterService for RpdbPosterService {
    fn service_name(&self) -> &'static str {
        "RPDB"
    }

    fn get_poster_url(&self, media_type: &str, id: &str) -> Option<String> {
        let (id_type, id_val) = resolve_poster_id(media_type, id)?;
        Some(format!(
            "https://api.ratingposterdb.com/{}/{id_type}/poster-default/{id_val}.jpg?fallback=true",
            self.api_key
        ))
    }

    async fn validate_api_key(&self, http: &reqwest::Client) -> Result<bool, ApiError> {
        let resp = http
            .get(format!("https://api.ratingposterdb.com/{}/isValid", self.api_key))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        Ok(json.get("valid").and_then(|v| v.as_bool()).unwrap_or(false))
    }
}

pub struct TopPosterService {
    api_key: String,
}

impl TopPosterService {
    pub fn new(api_key: String) -> Self {
        Self { api_key }
    }
}

#[async_trait]
impl PosterService for TopPosterService {
    fn service_name(&self) -> &'static str {
        "Top Poster"
    }

    fn get_poster_url(&self, media_type: &str, id: &str) -> Option<String> {
        let (id_type, id_val) = resolve_poster_id(media_type, id)?;
        Some(format!(
            "https://api.top-posters.com/{}/{id_type}/poster/{id_val}.jpg?fallback=true",
            self.api_key
        ))
    }

    async fn validate_api_key(&self, http: &reqwest::Client) -> Result<bool, ApiError> {
        let resp = http
            .get(format!("https://api.top-posters.com/auth/verify/{}", self.api_key))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        Ok(json.get("valid").and_then(|v| v.as_bool()).unwrap_or(false))
    }
}

pub struct AioRatingsPosterService {
    api_key: String,
    profile_id: String,
}

#[async_trait]
impl PosterService for AioRatingsPosterService {
    fn service_name(&self) -> &'static str {
        "AIOratings"
    }

    fn get_poster_url(&self, media_type: &str, id: &str) -> Option<String> {
        let (id_type, id_val) = resolve_poster_id(media_type, id)?;
        Some(format!(
            "https://apiv2.aioratings.com/{}/{}/{id_type}/poster/{id_val}.jpg",
            encode(&self.profile_id),
            encode(&self.api_key)
        ))
    }

    async fn validate_api_key(&self, http: &reqwest::Client) -> Result<bool, ApiError> {
        let resp = http
            .get(format!(
                "https://apiv2.aioratings.com/auth/verify/{}",
                encode(&self.api_key)
            ))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        Ok(resp.status().is_success())
    }
}

pub struct OpenPosterDbService {
    api_key: String,
    base_url: String,
    parameters: Option<String>,
}

#[async_trait]
impl PosterService for OpenPosterDbService {
    fn service_name(&self) -> &'static str {
        "OpenPosterDB"
    }

    fn get_poster_url(&self, media_type: &str, id: &str) -> Option<String> {
        let (id_type, id_val) = resolve_poster_id(media_type, id)?;
        let base = self.base_url.trim_end_matches('/');
        let mut url = format!("{base}/{}/{id_type}/poster-default/{id_val}.jpg", self.api_key);
        if let Some(ref p) = self.parameters {
            if !p.is_empty() {
                url.push('?');
                url.push_str(p.trim_start_matches('?'));
            }
        }
        Some(url)
    }

    async fn validate_api_key(&self, http: &reqwest::Client) -> Result<bool, ApiError> {
        let base = self.base_url.trim_end_matches('/');
        let resp = http
            .get(format!("{base}/{}/isValid", self.api_key))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let ok_status = resp.status().is_success();
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        Ok(json
            .get("valid")
            .and_then(|v| v.as_bool())
            .unwrap_or(ok_status))
    }
}

pub struct CustomPosterService {
    template: String,
}

#[async_trait]
impl PosterService for CustomPosterService {
    fn service_name(&self) -> &'static str {
        "Custom"
    }

    fn get_poster_url(&self, media_type: &str, id: &str) -> Option<String> {
        let parsed = IdParser::parse(id, media_type);
        let mut out = self
            .template
            .replace("{id}", id)
            .replace("{type}", media_type)
            .replace("{shape}", "poster");
        if let Some(p) = parsed {
            let key = format!("{{{}}}", p.external_type);
            out = out.replace(&key, &p.value);
        }
        if out.contains('{') {
            return None;
        }
        Some(out)
    }

    async fn validate_api_key(&self, _http: &reqwest::Client) -> Result<bool, ApiError> {
        Ok(!self.template.is_empty())
    }
}

fn resolve_poster_id(media_type: &str, id: &str) -> Option<(&'static str, String)> {
    let parsed = IdParser::parse(id, media_type)?;
    let id_type = match parsed.id_type {
        IdType::ImdbId => "imdb",
        IdType::ThemoviedbId => "tmdb",
        IdType::ThetvdbId => "tvdb",
        _ => return None,
    };
    Some((id_type, parsed.value))
}

pub fn create_poster_service(user_data: &UserData) -> Option<Box<dyn PosterService>> {
    let svc = user_data
        .poster_service
        .as_deref()
        .or_else(|| user_data.rpdb_api_key.as_ref().map(|_| "rpdb"))?;
    match svc {
        "rpdb" => user_data
            .rpdb_api_key
            .clone()
            .filter(|k| !k.is_empty())
            .map(|k| Box::new(RpdbPosterService::new(k)) as Box<dyn PosterService>),
        "top-poster" => user_data
            .top_poster_api_key
            .clone()
            .filter(|k| !k.is_empty())
            .map(|k| Box::new(TopPosterService::new(k)) as Box<dyn PosterService>),
        _ => None,
    }
}

pub fn create_poster_service_from_params(
    service: &str,
    api_key: &str,
    params: &HashMap<String, String>,
) -> Option<Box<dyn PosterService>> {
    match service {
        "rpdb" => Some(Box::new(RpdbPosterService::new(api_key.to_string()))),
        "top-poster" => Some(Box::new(TopPosterService::new(api_key.to_string()))),
        "aioratings" => Some(Box::new(AioRatingsPosterService {
            api_key: api_key.to_string(),
            profile_id: params
                .get("profileId")
                .cloned()
                .unwrap_or_else(|| "default".to_string()),
        })),
        "openposterdb" => Some(Box::new(OpenPosterDbService {
            api_key: api_key.to_string(),
            base_url: params
                .get("baseUrl")
                .cloned()
                .unwrap_or_else(|| "https://api.openposterdb.com".to_string()),
            parameters: params.get("parameters").cloned(),
        })),
        "custom" => Some(Box::new(CustomPosterService {
            template: api_key.to_string(),
        })),
        _ => None,
    }
}

pub fn apply_poster_to_catalog(metas: &mut [MetaPreview], user_data: &UserData) {
    let Some(svc) = create_poster_service(user_data) else {
        return;
    };
    for item in metas.iter_mut() {
        if let Some(poster) = svc.get_poster_url(&item.meta_type, &item.id) {
            item.poster = Some(poster);
        }
    }
}

pub fn apply_poster_to_meta(meta: &mut Meta, user_data: &UserData) {
    let Some(svc) = create_poster_service(user_data) else {
        return;
    };
    if let Some(poster) = svc.get_poster_url(&meta.meta_type, &meta.id) {
        meta.poster = Some(poster);
    }
}
