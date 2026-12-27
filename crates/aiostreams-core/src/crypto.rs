use aes::cipher::{block_padding::Pkcs7, BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine as _,
};
use flate2::{read::ZlibDecoder, write::ZlibEncoder, Compression};
use hmac::{Hmac, Mac};
use once_cell::sync::Lazy;
use pbkdf2::pbkdf2_hmac;
use rand::rngs::OsRng;
use rand::RngCore;
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256, Sha512};
use std::io::{Read, Write};
use uuid::Uuid;

use crate::config::GLOBAL_CONFIG;
use crate::error::{ApiError, ErrorCode};

type Aes256CbcEnc = cbc::Encryptor<aes::Aes256>;
type Aes256CbcDec = cbc::Decryptor<aes::Aes256>;
type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Serialize, Deserialize)]
struct EncryptedEnvelope {
    #[serde(alias = "iv")]
    i: String,
    #[serde(alias = "encrypted")]
    e: String,
    #[serde(alias = "type")]
    t: String,
}

/// URL-safe Base64 encoding without padding (matches Node's `toUrlSafeBase64`).
pub fn to_url_safe_base64(input: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(input)
}

/// URL-safe Base64 decoding tolerating missing padding (matches Node's `fromUrlSafeBase64`).
pub fn from_url_safe_base64(input: &str) -> Result<Vec<u8>, ApiError> {
    let normalized = input.trim().trim_end_matches('=');
    URL_SAFE_NO_PAD
        .decode(normalized)
        .map_err(|e| ApiError::with_message(ErrorCode::EncryptionError, format!("Invalid base64: {e}")))
}

/// Compresses UTF-8 text with zlib (RFC 1950, level 9), matching `zlib.deflateSync`.
pub fn compress_data(data: &str) -> Result<Vec<u8>, ApiError> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::best());
    encoder
        .write_all(data.as_bytes())
        .map_err(|e| ApiError::with_message(ErrorCode::EncryptionError, e.to_string()))?;
    encoder
        .finish()
        .map_err(|e| ApiError::with_message(ErrorCode::EncryptionError, e.to_string()))
}

/// Decompresses zlib-compressed bytes back into a UTF-8 string.
pub fn decompress_data(data: &[u8]) -> Result<String, ApiError> {
    let mut decoder = ZlibDecoder::new(data);
    let mut out = String::new();
    decoder
        .read_to_string(&mut out)
        .map_err(|e| ApiError::with_message(ErrorCode::EncryptionError, e.to_string()))?;
    Ok(out)
}

/// Checks if a string matches AIOStreams's encrypted envelope (`{ t: "a" | "aioEncrypt", ... }`).
pub fn is_encrypted(data: &str) -> bool {
    if !data.starts_with("eyJ") {
        return false;
    }
    let Ok(decoded) = from_url_safe_base64(data) else {
        return false;
    };
    let Ok(env) = serde_json::from_slice::<EncryptedEnvelope>(&decoded) else {
        return false;
    };
    matches!(env.t.as_str(), "a" | "aioEncrypt")
}

/// Encrypts a string using zlib deflate + AES-256-CBC with a random 16-byte IV.
pub fn encrypt_string(data: &str, secret_key: Option<&[u8; 32]>) -> Result<String, ApiError> {
    let key = secret_key.unwrap_or(&GLOBAL_CONFIG.secret_key);
    let compressed = compress_data(data)?;
    let mut iv = [0u8; 16];
    OsRng.fill_bytes(&mut iv);

    let encryptor = Aes256CbcEnc::new_from_slices(key, &iv)
        .map_err(|e| ApiError::with_message(ErrorCode::EncryptionError, e.to_string()))?;
    let ciphertext = encryptor.encrypt_padded_vec_mut::<Pkcs7>(&compressed);

    let envelope = EncryptedEnvelope {
        i: STANDARD.encode(iv),
        e: STANDARD.encode(ciphertext),
        t: "a".to_string(),
    };
    let json = serde_json::to_vec(&envelope)
        .map_err(|e| ApiError::with_message(ErrorCode::EncryptionError, e.to_string()))?;
    Ok(to_url_safe_base64(&json))
}

/// Decrypts an AIOStreams AES-256-CBC + zlib envelope.
pub fn decrypt_string(data: &str, secret_key: Option<&[u8; 32]>) -> Result<String, ApiError> {
    if !is_encrypted(data) {
        return Err(ApiError::with_message(
            ErrorCode::EncryptionError,
            "Failed to decrypt data",
        ));
    }
    let key = secret_key.unwrap_or(&GLOBAL_CONFIG.secret_key);
    let raw_env = from_url_safe_base64(data)?;
    let env: EncryptedEnvelope = serde_json::from_slice(&raw_env)
        .map_err(|_| ApiError::with_message(ErrorCode::EncryptionError, "Failed to decrypt data"))?;

    let iv = STANDARD
        .decode(env.i)
        .map_err(|_| ApiError::with_message(ErrorCode::EncryptionError, "Failed to decrypt data"))?;
    let ciphertext = STANDARD
        .decode(env.e)
        .map_err(|_| ApiError::with_message(ErrorCode::EncryptionError, "Failed to decrypt data"))?;

    let decryptor = Aes256CbcDec::new_from_slices(key, &iv)
        .map_err(|_| ApiError::with_message(ErrorCode::EncryptionError, "Failed to decrypt data"))?;
    let plaintext = decryptor
        .decrypt_padded_vec_mut::<Pkcs7>(&ciphertext)
        .map_err(|_| ApiError::with_message(ErrorCode::EncryptionError, "Failed to decrypt data"))?;

    decompress_data(&plaintext)
        .map_err(|_| ApiError::with_message(ErrorCode::EncryptionError, "Failed to decrypt data"))
}

pub fn get_simple_text_hash(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    hex::encode(digest)
}

pub fn hmac_sha256_hex(secret: &[u8], data: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(data.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

pub fn get_text_hash(text: &str) -> Result<String, ApiError> {
    bcrypt::hash(text, 10)
        .map_err(|e| ApiError::with_message(ErrorCode::EncryptionError, e.to_string()))
}

pub fn verify_hash(text: &str, stored_hash: &str) -> bool {
    bcrypt::verify(text, stored_hash).unwrap_or(false)
}

pub fn derive_key(password: &str, salt_hex: Option<&str>) -> ([u8; 32], String) {
    let salt_string = match salt_hex {
        Some(s) => s.to_string(),
        None => {
            let mut salt = [0u8; 16];
            OsRng.fill_bytes(&mut salt);
            hex::encode(salt)
        }
    };
    let salt_bytes = hex::decode(&salt_string).unwrap_or_else(|_| salt_string.as_bytes().to_vec());
    let mut key = [0u8; 32];
    pbkdf2_hmac::<Sha512>(password.as_bytes(), &salt_bytes, 100_000, &mut key);
    (key, salt_string)
}

pub fn generate_uuid() -> String {
    Uuid::new_v4().to_string()
}

/// Supported external ID types parsed from Stremio video IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum IdType {
    ImdbId,
    MalId,
    ThetvdbId,
    ThemoviedbId,
    KitsuId,
    AnilistId,
    AnidbId,
    AnimePlanetId,
    AnimecountdownId,
    AnisearchId,
    NotifyMoeId,
    SimklId,
}

impl IdType {
    pub fn external_type(self) -> &'static str {
        match self {
            Self::ImdbId => "imdb_id",
            Self::MalId => "mal_id",
            Self::ThetvdbId => "thetvdb_id",
            Self::ThemoviedbId => "themoviedb_id",
            Self::KitsuId => "kitsu_id",
            Self::AnilistId => "anilist_id",
            Self::AnidbId => "anidb_id",
            Self::AnimePlanetId => "anime-planet_id",
            Self::AnimecountdownId => "animecountdown_id",
            Self::AnisearchId => "anisearch_id",
            Self::NotifyMoeId => "notify.moe_id",
            Self::SimklId => "simkl_id",
        }
    }

    pub fn prefixes(self) -> &'static [&'static str] {
        match self {
            Self::ImdbId => &["tt", "imdb"],
            Self::MalId => &["mal"],
            Self::ThetvdbId => &["tvdb"],
            Self::ThemoviedbId => &["tmdb"],
            Self::KitsuId => &["kitsu"],
            Self::AnilistId => &["anilist"],
            Self::AnidbId => &["anidb", "anidb_id", "anidbid"],
            Self::AnimePlanetId => &["animeplanet", "ap"],
            Self::AnimecountdownId => &["acd"],
            Self::AnisearchId => &["anisearch"],
            Self::NotifyMoeId => &["notifymoe", "nm"],
            Self::SimklId => &["simkl"],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedId {
    pub id_type: IdType,
    pub value: String,
    pub full_id: String,
    pub external_type: &'static str,
    pub media_type: String,
    pub season: Option<String>,
    pub episode: Option<String>,
}

impl ParsedId {
    pub fn generate(&self, season: Option<&str>, episode: Option<&str>) -> String {
        match self.id_type {
            IdType::ImdbId => match (season, episode) {
                (Some(s), Some(e)) => format!("{}:{}:{}", self.value, s, e),
                _ => self.value.clone(),
            },
            IdType::ThetvdbId => format!(
                "tvdb:{}:{}:{}",
                self.value,
                season.unwrap_or("1"),
                episode.unwrap_or("1")
            ),
            IdType::ThemoviedbId => format!(
                "tmdb:{}:{}:{}",
                self.value,
                season.unwrap_or("1"),
                episode.unwrap_or("1")
            ),
            IdType::MalId => format!("mal:{}:{}", self.value, episode.unwrap_or("1")),
            IdType::KitsuId => format!("kitsu:{}:{}", self.value, episode.unwrap_or("1")),
            IdType::AnilistId => format!("anilist:{}:{}", self.value, episode.unwrap_or("1")),
            IdType::AnidbId => format!("anidb:{}:{}", self.value, episode.unwrap_or("1")),
            IdType::AnimePlanetId => {
                format!("animeplanet:{}:{}", self.value, episode.unwrap_or("1"))
            }
            IdType::AnimecountdownId => format!("acd:{}:{}", self.value, episode.unwrap_or("1")),
            IdType::AnisearchId => format!("anisearch:{}:{}", self.value, episode.unwrap_or("1")),
            IdType::NotifyMoeId => format!("notifymoe:{}:{}", self.value, episode.unwrap_or("1")),
            IdType::SimklId => format!("simkl:{}:{}", self.value, episode.unwrap_or("1")),
        }
    }
}

struct IdPattern {
    id_type: IdType,
    regex: Regex,
    prefix_tt: bool,
}

static ID_PATTERNS: Lazy<Vec<IdPattern>> = Lazy::new(|| {
    vec![
        IdPattern {
            id_type: IdType::ImdbId,
            regex: Regex::new(r"^(?:tt|imdb)[:-]?(?P<id>\d+)(?::(?P<season>\d+):(?P<episode>\d+))?$")
                .unwrap(),
            prefix_tt: true,
        },
        IdPattern {
            id_type: IdType::MalId,
            regex: Regex::new(r"^mal[:-]?(?P<id>\d+)(?::(?P<episode>\d+))?$").unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::ThetvdbId,
            regex: Regex::new(r"^tvdb[:-]?(?P<id>\d+)(?::(?P<season>\d+):(?P<episode>\d+))?$")
                .unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::ThemoviedbId,
            regex: Regex::new(r"^tmdb[:-]?(?P<id>\d+)(?::(?P<season>\d+):(?P<episode>\d+))?$")
                .unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::KitsuId,
            regex: Regex::new(r"^kitsu[:-]?(?P<id>\d+)(?::(?P<episode>\d+))?$").unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::AnilistId,
            regex: Regex::new(r"^anilist[:-]?(?P<id>\d+)(?::(?P<episode>\d+))?$").unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::AnidbId,
            regex: Regex::new(r"^(?:anidb|anidb_id|anidbid)[:-]?(?P<id>\d+)(?::(?P<episode>\d+))?$")
                .unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::AnimePlanetId,
            regex: Regex::new(r"^(?:animeplanet|ap)[:-]?(?P<id>\d+)$").unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::AnimecountdownId,
            regex: Regex::new(r"^acd[:-]?(?P<id>\d+)$").unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::AnisearchId,
            regex: Regex::new(r"^anisearch[:-]?(?P<id>\d+)$").unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::NotifyMoeId,
            regex: Regex::new(r"^(?:notifymoe|nm)[:-]?(?P<id>[a-zA-Z0-9]+)$").unwrap(),
            prefix_tt: false,
        },
        IdPattern {
            id_type: IdType::SimklId,
            regex: Regex::new(r"^simkl[:-]?(?P<id>\d+)$").unwrap(),
            prefix_tt: false,
        },
    ]
});

pub struct IdParser;

impl IdParser {
    pub fn parse(stremio_id: &str, media_type: &str) -> Option<ParsedId> {
        for pat in ID_PATTERNS.iter() {
            if let Some(caps) = pat.regex.captures(stremio_id) {
                let raw_id = caps.name("id")?.as_str();
                let value = if pat.prefix_tt {
                    format!("tt{raw_id}")
                } else {
                    raw_id.to_string()
                };
                let season = caps.name("season").map(|m| m.as_str().to_string());
                let episode = caps.name("episode").map(|m| m.as_str().to_string());
                return Some(ParsedId {
                    id_type: pat.id_type,
                    value,
                    full_id: stremio_id.to_string(),
                    external_type: pat.id_type.external_type(),
                    media_type: media_type.to_string(),
                    season,
                    episode,
                });
            }
        }
        None
    }

    pub fn get_prefixes(types: &[IdType]) -> Vec<&'static str> {
        types
            .iter()
            .flat_map(|t| t.prefixes().iter().copied())
            .collect()
    }
}
