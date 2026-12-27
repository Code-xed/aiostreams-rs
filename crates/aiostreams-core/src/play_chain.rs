use futures::future::select_ok;
use std::collections::HashMap;
use urlencoding::encode;

use crate::debrid::{
    decode_fallback_key, encode_fallback_key, parse_playback_url, resolve_playback_target,
    FallbackStreamEntry, ParsedPlaybackUrl, PLAYBACK_PATH_PREFIX,
};
use crate::error::{ApiError, ErrorCode};
use crate::models::{FailoverVariant, ParsedStream, UserData};

/// Attaches failover variant entries and PlayChain fallback keys onto playback URLs
/// when failover is enabled in `user_data`.
pub fn build_play_chain(streams: &mut [ParsedStream], user_data: &UserData) {
    let cfg = match user_data.failover.as_ref() {
        Some(f) if f.enabled.unwrap_or(false) => f,
        _ => return,
    };

    let max_fallbacks = cfg.count.unwrap_or(3);
    if max_fallbacks == 0 {
        return;
    }

    // Group candidate fallback streams by release_key (or fallback to global list across streams)
    let mut parsed_entries: Vec<(usize, ParsedPlaybackUrl)> = Vec::new();
    for (idx, stream) in streams.iter().enumerate() {
        if let Some(url) = stream.url.as_deref() {
            if let Some(parsed) = parse_playback_url(url) {
                parsed_entries.push((idx, parsed));
            }
        }
    }

    if parsed_entries.len() < 2 {
        return;
    }

    let mut groups: HashMap<String, Vec<(usize, ParsedPlaybackUrl)>> = HashMap::new();
    for (idx, parsed) in parsed_entries {
        let key = streams[idx]
            .release_key
            .clone()
            .filter(|k| !k.is_empty())
            .unwrap_or_else(|| "__all__".to_string());
        groups.entry(key).or_default().push((idx, parsed));
    }

    for (_, group) in groups {
        if group.len() < 2 {
            continue;
        }
        for (pos, (primary_idx, primary_parsed)) in group.iter().enumerate() {
            let mut entries = Vec::new();
            let mut variants = Vec::new();

            for (cand_pos, (cand_idx, cand_parsed)) in group.iter().enumerate() {
                if cand_pos == pos {
                    continue;
                }
                if entries.len() >= max_fallbacks {
                    break;
                }
                entries.push(FallbackStreamEntry {
                    store_auth: cand_parsed.store_auth.clone(),
                    file_info: cand_parsed.file_info.clone(),
                    filename: streams[*cand_idx].filename.clone(),
                });
                if let Some(cand_url) = streams[*cand_idx].url.clone() {
                    variants.push(FailoverVariant {
                        url: cand_url,
                        variant_type: streams[*cand_idx].stream_type.clone(),
                        service_id: streams[*cand_idx].service.as_ref().map(|s| s.id.clone()),
                        filename: streams[*cand_idx].filename.clone(),
                        identity: Some(streams[*cand_idx].id.clone()),
                        kind: Some("fallback".to_string()),
                        proxied: streams[*cand_idx].proxied,
                    });
                }
            }

            if entries.is_empty() {
                continue;
            }

            if let Ok(fallback_key) = encode_fallback_key(&entries) {
                if let Some(orig_url) = streams[*primary_idx].url.as_deref() {
                    if let Some(rewritten) = inject_fallback_key(
                        orig_url,
                        &fallback_key,
                        &primary_parsed.metadata_id,
                        &primary_parsed.filename,
                    ) {
                        streams[*primary_idx].url = Some(rewritten);
                    }
                }
                streams[*primary_idx].failover_variants = Some(variants);
            }
        }
    }
}

fn inject_fallback_key(
    url: &str,
    fallback_key: &str,
    metadata_id: &str,
    filename: &str,
) -> Option<String> {
    let idx = url.find(PLAYBACK_PATH_PREFIX)?;
    let prefix = &url[..idx + PLAYBACK_PATH_PREFIX.len()];
    let tail = &url[idx + PLAYBACK_PATH_PREFIX.len()..];
    let mut parts = tail.split('/');
    let store_auth_seg = parts.next()?;
    let _old_fallback = parts.next()?;
    let file_info_seg = parts.next()?;
    Some(format!(
        "{prefix}{store_auth_seg}/{}/{file_info_seg}/{}/{}",
        encode(fallback_key),
        encode(metadata_id),
        encode(filename)
    ))
}

/// Resolves a PlayChain playback URL: tries the primary store first, and on error walks/races
/// any embedded fallback chain entries.
pub async fn run_play_chain(
    http: &reqwest::Client,
    parsed: &ParsedPlaybackUrl,
    stremthru_url: Option<String>,
    parallel_fallback: bool,
) -> Result<String, ApiError> {
    let primary_err = match resolve_playback_target(
        http,
        &parsed.store_auth,
        &parsed.file_info,
        stremthru_url.clone(),
    )
    .await
    {
        Ok(url) if !url.is_empty() => return Ok(url),
        Ok(_) => ApiError::with_message(ErrorCode::NotFound, "Empty playback URL from primary"),
        Err(e) => e,
    };

    let Some(ref fallback_key) = parsed.fallback_key else {
        return Err(primary_err);
    };

    let fallbacks = decode_fallback_key(fallback_key)?;
    if fallbacks.is_empty() {
        return Err(primary_err);
    }

    if parallel_fallback {
        let futs: Vec<_> = fallbacks
            .iter()
            .map(|entry| {
                let st = stremthru_url.clone();
                Box::pin(async move {
                    resolve_playback_target(http, &entry.store_auth, &entry.file_info, st).await
                })
            })
            .collect();
        if let Ok((url, _rest)) = select_ok(futs).await {
            return Ok(url);
        }
        return Err(primary_err);
    }

    for entry in &fallbacks {
        if let Ok(url) =
            resolve_playback_target(http, &entry.store_auth, &entry.file_info, stremthru_url.clone())
                .await
        {
            if !url.is_empty() {
                return Ok(url);
            }
        }
    }

    Err(primary_err)
}
