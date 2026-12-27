use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use urlencoding::encode;

use crate::config::GLOBAL_CONFIG;
use crate::constants::BUILTIN_PROXY_PATH_PREFIX;
use crate::crypto::{decrypt_string, encrypt_string, from_url_safe_base64, to_url_safe_base64};
use crate::error::{ApiError, ErrorCode};
use crate::models::StreamProxyConfig;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyStreamInput {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_headers: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_headers: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuiltinProxyAuth {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuiltinProxyStreamPayload {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_headers: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_headers: Option<HashMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "type")]
    pub stream_type: Option<String>,
}

#[async_trait]
pub trait StreamProxy: Send + Sync {
    fn id(&self) -> &str;
    async fn generate_urls(&self, streams: &[ProxyStreamInput]) -> Result<Vec<String>, ApiError>;
    async fn get_public_ip(&self, http: &reqwest::Client) -> Result<Option<String>, ApiError>;
}

pub struct BuiltinProxy {
    config: StreamProxyConfig,
}

impl BuiltinProxy {
    pub fn new(config: StreamProxyConfig) -> Result<Self, ApiError> {
        let creds = config.credentials.as_deref().unwrap_or("");
        Self::validate_auth(creds)?;
        Ok(Self { config })
    }

    pub fn validate_auth(auth: &str) -> Result<BuiltinProxyAuth, ApiError> {
        let (username, password) = auth.split_once(':').ok_or_else(|| {
            ApiError::with_message(ErrorCode::Unauthorized, "Invalid AIOStreams auth format")
        })?;
        if !GLOBAL_CONFIG.auth_users.is_empty() {
            let expected = GLOBAL_CONFIG.auth_users.get(username);
            if expected.map(|p| p.as_str()) != Some(password) {
                return Err(ApiError::with_message(
                    ErrorCode::Unauthorized,
                    "Invalid AIOStreams auth credentials",
                ));
            }
        }
        Ok(BuiltinProxyAuth {
            username: username.to_string(),
            password: password.to_string(),
        })
    }

    pub fn decode_token(token: &str) -> Result<(BuiltinProxyAuth, BuiltinProxyStreamPayload), ApiError> {
        let mut parts = token.splitn(3, '.');
        let mode = parts.next().ok_or_else(|| ApiError::new(ErrorCode::BadRequest))?;
        let auth_part = parts.next().ok_or_else(|| ApiError::new(ErrorCode::BadRequest))?;
        let data_part = parts.next().ok_or_else(|| ApiError::new(ErrorCode::BadRequest))?;

        let (auth_json, data_json) = match mode {
            "e" => (
                decrypt_string(auth_part, None)?,
                decrypt_string(data_part, None)?,
            ),
            "u" => (
                String::from_utf8(from_url_safe_base64(auth_part)?).map_err(|_| {
                    ApiError::with_message(ErrorCode::BadRequest, "Invalid UTF-8 in proxy auth")
                })?,
                String::from_utf8(from_url_safe_base64(data_part)?).map_err(|_| {
                    ApiError::with_message(ErrorCode::BadRequest, "Invalid UTF-8 in proxy payload")
                })?,
            ),
            _ => {
                return Err(ApiError::with_message(
                    ErrorCode::BadRequest,
                    "Invalid proxy token mode",
                ))
            }
        };

        let auth: BuiltinProxyAuth = serde_json::from_str(&auth_json)
            .map_err(|e| ApiError::with_message(ErrorCode::BadRequest, e.to_string()))?;
        Self::validate_auth(&format!("{}:{}", auth.username, auth.password))?;
        let payload: BuiltinProxyStreamPayload = serde_json::from_str(&data_json)
            .map_err(|e| ApiError::with_message(ErrorCode::BadRequest, e.to_string()))?;

        Ok((auth, payload))
    }
}

#[async_trait]
impl StreamProxy for BuiltinProxy {
    fn id(&self) -> &str {
        "builtin"
    }

    async fn generate_urls(&self, streams: &[ProxyStreamInput]) -> Result<Vec<String>, ApiError> {
        let auth = Self::validate_auth(self.config.credentials.as_deref().unwrap_or(""))?;
        let auth_json = serde_json::to_string(&auth)
            .map_err(|e| ApiError::with_message(ErrorCode::EncryptionError, e.to_string()))?;
        let encrypted_auth = encrypt_string(&auth_json, None)?;
        let base_url = self
            .config
            .public_url
            .as_deref()
            .or(self.config.url.as_deref())
            .unwrap_or(&GLOBAL_CONFIG.base_url)
            .trim_end_matches('/');

        let mut urls = Vec::with_capacity(streams.len());
        for s in streams {
            let payload = BuiltinProxyStreamPayload {
                url: s.url.clone(),
                filename: s.filename.clone(),
                request_headers: s.request_headers.clone(),
                response_headers: s.response_headers.clone(),
                stream_type: Some("stream".to_string()),
            };
            let payload_json = serde_json::to_string(&payload)
                .map_err(|e| ApiError::with_message(ErrorCode::EncryptionError, e.to_string()))?;
            let encrypted_payload = encrypt_string(&payload_json, None)?;
            let fname = encode(s.filename.as_deref().unwrap_or("stream"));
            urls.push(format!(
                "{base_url}{BUILTIN_PROXY_PATH_PREFIX}e.{encrypted_auth}.{encrypted_payload}/{fname}"
            ));
        }
        Ok(urls)
    }

    async fn get_public_ip(&self, http: &reqwest::Client) -> Result<Option<String>, ApiError> {
        if let Some(ref ip) = self.config.public_ip {
            return Ok(Some(ip.clone()));
        }
        let resp = http
            .get("https://checkip.amazonaws.com")
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let ip = resp.text().await.unwrap_or_default().trim().to_string();
        if ip.is_empty() {
            Ok(None)
        } else {
            Ok(Some(ip))
        }
    }
}

pub struct MediaFlowProxy {
    config: StreamProxyConfig,
}

impl MediaFlowProxy {
    pub fn new(config: StreamProxyConfig) -> Result<Self, ApiError> {
        if config.url.as_deref().unwrap_or("").is_empty() {
            return Err(ApiError::with_message(
                ErrorCode::BadRequest,
                "MediaFlow proxy URL is required",
            ));
        }
        Ok(Self { config })
    }
}

#[async_trait]
impl StreamProxy for MediaFlowProxy {
    fn id(&self) -> &str {
        "mediaflow"
    }

    async fn generate_urls(&self, streams: &[ProxyStreamInput]) -> Result<Vec<String>, ApiError> {
        let base = self
            .config
            .public_url
            .as_deref()
            .or(self.config.url.as_deref())
            .unwrap_or_default()
            .trim_end_matches('/');
        let pass = self.config.credentials.as_deref().unwrap_or("");
        let mut urls = Vec::with_capacity(streams.len());
        for s in streams {
            let mut url = format!(
                "{base}/proxy/stream?d={}&api_password={}",
                encode(&s.url),
                encode(pass)
            );
            if let Some(ref req_headers) = s.request_headers {
                for (k, v) in req_headers {
                    url.push_str(&format!("&h_{}={}", encode(k), encode(v)));
                }
            }
            urls.push(url);
        }
        Ok(urls)
    }

    async fn get_public_ip(&self, http: &reqwest::Client) -> Result<Option<String>, ApiError> {
        if let Some(ref ip) = self.config.public_ip {
            return Ok(Some(ip.clone()));
        }
        let base = self.config.url.as_deref().unwrap_or_default().trim_end_matches('/');
        let pass = self.config.credentials.as_deref().unwrap_or("");
        let resp = http
            .get(format!("{base}/proxy/ip?api_password={}", encode(pass)))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        Ok(json.get("ip").and_then(|v| v.as_str()).map(String::from))
    }
}

pub struct StremThruProxy {
    config: StreamProxyConfig,
}

impl StremThruProxy {
    pub fn new(config: StreamProxyConfig) -> Result<Self, ApiError> {
        if config.url.as_deref().unwrap_or("").is_empty() {
            return Err(ApiError::with_message(
                ErrorCode::BadRequest,
                "StremThru proxy URL is required",
            ));
        }
        Ok(Self { config })
    }
}

#[async_trait]
impl StreamProxy for StremThruProxy {
    fn id(&self) -> &str {
        "stremthru"
    }

    async fn generate_urls(&self, streams: &[ProxyStreamInput]) -> Result<Vec<String>, ApiError> {
        let base = self
            .config
            .public_url
            .as_deref()
            .or(self.config.url.as_deref())
            .unwrap_or_default()
            .trim_end_matches('/');
        let creds = to_url_safe_base64(self.config.credentials.as_deref().unwrap_or("").as_bytes());
        let mut urls = Vec::with_capacity(streams.len());
        for s in streams {
            urls.push(format!(
                "{base}/v0/proxy?token={}&url={}",
                encode(&creds),
                encode(&s.url)
            ));
        }
        Ok(urls)
    }

    async fn get_public_ip(&self, http: &reqwest::Client) -> Result<Option<String>, ApiError> {
        if let Some(ref ip) = self.config.public_ip {
            return Ok(Some(ip.clone()));
        }
        let base = self.config.url.as_deref().unwrap_or_default().trim_end_matches('/');
        let resp = http
            .get(format!("{base}/v0/meta/ip"))
            .send()
            .await
            .map_err(|e| ApiError::with_message(ErrorCode::UpstreamError, e.to_string()))?;
        let json: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
        Ok(json
            .get("data")
            .and_then(|d| d.get("ip"))
            .and_then(|v| v.as_str())
            .map(String::from))
    }
}

pub fn create_proxy(config: StreamProxyConfig) -> Result<Box<dyn StreamProxy>, ApiError> {
    match config.id.as_deref() {
        Some("builtin") => Ok(Box::new(BuiltinProxy::new(config)?)),
        Some("mediaflow") => Ok(Box::new(MediaFlowProxy::new(config)?)),
        Some("stremthru") => Ok(Box::new(StremThruProxy::new(config)?)),
        other => Err(ApiError::with_message(
            ErrorCode::BadRequest,
            format!("Unsupported proxy service: {other:?}"),
        )),
    }
}
