use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};

use aiostreams_core::auth::{check_auth_token, AuthTokenCheck, Permission};
use aiostreams_core::crypto::generate_uuid;
use aiostreams_core::nntp::{
    fetch_nzb_range, fetch_torrent_range, parse_magnet_trackers, parse_magnet_uri, parse_nzb_xml,
    parse_torrent_bytes, NzbSegment, TorrentStreamMeta, USENET_METRICS,
};

use crate::state::{ApiResponse, AppState};

#[derive(Debug, Deserialize)]
struct SabQuery {
    mode: Option<String>,
    apikey: Option<String>,
    name: Option<String>,
    nzbname: Option<String>,
    cat: Option<String>,
    value: Option<String>,
    limit: Option<usize>,
}

pub fn sabnzbd_router() -> Router<AppState> {
    Router::new()
        .route("/", get(|| async { Redirect::temporary("/dashboard/engine/library") }))
        .route("/api", get(sabnzbd_api).post(sabnzbd_api))
}

async fn sabnzbd_api(
    State(state): State<AppState>,
    Query(q): Query<SabQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let mode = q.mode.as_deref().unwrap_or("version");
    if mode == "version" {
        return (StatusCode::OK, Json(json!({ "version": "4.3.0" }))).into_response();
    }
    let api_key = q.apikey.as_deref().or_else(|| {
        headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
    });
    if let AuthTokenCheck::Err { reason } = check_auth_token(api_key, Some(Permission::Sabnzbd)) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "status": false, "error": reason })),
        )
            .into_response();
    }

    let owner = match check_auth_token(api_key, Some(Permission::Sabnzbd)) {
        AuthTokenCheck::Ok { username, .. } => Some(username),
        _ => None,
    };

    match mode {
        "auth" => (StatusCode::OK, Json(json!({ "auth": "apikey" }))).into_response(),
        "get_cats" => (
            StatusCode::OK,
            Json(json!({ "categories": ["*", "tv", "movies", "anime", "audio"] })),
        )
            .into_response(),
        "get_scripts" => (StatusCode::OK, Json(json!({ "scripts": [] }))).into_response(),
        "get_config" => (
            StatusCode::OK,
            Json(json!({
                "config": {
                    "misc": {
                        "complete_dir": "/usenet/completed",
                        "download_dir": "/usenet/content",
                        "api_key": api_key.unwrap_or(""),
                    },
                    "categories": [
                        { "name": "*", "dir": "" },
                        { "name": "tv", "dir": "tv" },
                        { "name": "movies", "dir": "movies" },
                        { "name": "anime", "dir": "anime" },
                    ]
                }
            })),
        )
            .into_response(),
        "addurl" => {
            let Some(url) = q.name.as_deref().filter(|s| !s.trim().is_empty()) else {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "status": false, "error": "name url required" })),
                )
                    .into_response();
            };
            let cat = q.cat.as_deref().filter(|c| !c.is_empty() && *c != "*");
            let custom_name = q.nzbname.as_deref().filter(|s| !s.is_empty());
            let mut nzb_id = generate_uuid();
            let mut title = custom_name.unwrap_or(url).to_string();
            let mut total_bytes = 0u64;
            let mut file_rows = Vec::new();
            if let Ok(resp) = state
                .http
                .get(url)
                .timeout(std::time::Duration::from_secs(20))
                .send()
                .await
            {
                if resp.status().is_success() {
                    if let Ok(xml) = resp.text().await {
                        if let Ok(parsed) = parse_nzb_xml(&xml) {
                            nzb_id = parsed.nzb_hash.clone();
                            if custom_name.is_none() {
                                title = parsed.name.clone();
                            }
                            total_bytes = parsed.total_bytes;
                            for f in parsed.files {
                                let seg_json = serde_json::to_string(&f.segments).ok();
                                file_rows.push((
                                    f.name.clone(),
                                    f.name,
                                    f.total_bytes,
                                    None,
                                    seg_json,
                                ));
                            }
                        }
                    }
                }
            }
            let rk = format!("nh1:{nzb_id}");
            let _ = state
                .db
                .engine_library_upsert(
                    "usenet",
                    &nzb_id,
                    &title,
                    cat,
                    "arr",
                    "ready",
                    owner.as_deref(),
                    Some(&rk),
                    Some(url),
                    None,
                    false,
                    false,
                    true,
                    total_bytes,
                    file_rows,
                )
                .await;
            (
                StatusCode::OK,
                Json(json!({ "status": true, "nzo_ids": [format!("SABnzbd_nzo_{nzb_id}")] })),
            )
                .into_response()
        }
        "addfile" => {
            let text = String::from_utf8_lossy(&body);
            let cat = q.cat.as_deref().filter(|c| !c.is_empty() && *c != "*");
            if let Ok(parsed) = parse_nzb_xml(&text) {
                let nzb_id = parsed.nzb_hash.clone();
                let title = q.nzbname.clone().unwrap_or(parsed.name);
                let files: Vec<_> = parsed
                    .files
                    .into_iter()
                    .map(|f| {
                        let seg_json = serde_json::to_string(&f.segments).ok();
                        (f.name.clone(), f.name, f.total_bytes, None, seg_json)
                    })
                    .collect();
                let rk = format!("nh1:{nzb_id}");
                let _ = state
                    .db
                    .engine_library_upsert(
                        "usenet",
                        &nzb_id,
                        &title,
                        cat,
                        "arr",
                        "ready",
                        owner.as_deref(),
                        Some(&rk),
                        None,
                        None,
                        false,
                        false,
                        true,
                        parsed.total_bytes,
                        files,
                    )
                    .await;
                return (
                    StatusCode::OK,
                    Json(json!({ "status": true, "nzo_ids": [format!("SABnzbd_nzo_{nzb_id}")] })),
                )
                    .into_response();
            }
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "status": false, "error": "Invalid NZB payload" })),
            )
                .into_response()
        }
        "queue" => {
            let sub = q.name.as_deref().unwrap_or("");
            if sub == "delete" {
                if let Some(id_raw) = q.value.as_deref() {
                    let id = id_raw.strip_prefix("SABnzbd_nzo_").unwrap_or(id_raw);
                    let _ = state.db.engine_library_delete("usenet", id).await;
                }
                return (StatusCode::OK, Json(json!({ "status": true }))).into_response();
            }
            if sub == "purge" {
                let _ = state.db.engine_library_clear("usenet").await;
                return (StatusCode::OK, Json(json!({ "status": true }))).into_response();
            }
            let (bps, _, _, _, _) = USENET_METRICS.live_rates();
            (
                StatusCode::OK,
                Json(json!({
                    "queue": {
                        "paused": false,
                        "slots": [],
                        "noofslots": 0,
                        "status": "Idle",
                        "kbpersec": format!("{:.1}", (bps as f64) / 1024.0),
                        "speed": format!("{} KB/s", bps / 1024),
                    }
                })),
            )
                .into_response()
        }
        "history" => {
            let sub = q.name.as_deref().unwrap_or("");
            if sub == "delete" {
                if let Some(id_raw) = q.value.as_deref() {
                    let id = id_raw.strip_prefix("SABnzbd_nzo_").unwrap_or(id_raw);
                    let _ = state.db.engine_library_hide("usenet", id).await;
                }
                return (StatusCode::OK, Json(json!({ "status": true }))).into_response();
            }
            let jobs = state
                .db
                .engine_library_share_jobs("usenet")
                .await
                .unwrap_or_default();
            let lim = q.limit.unwrap_or(50);
            let mut slots = Vec::new();
            for (id, name, cat, client_added, hidden, added_at) in jobs.into_iter().take(lim) {
                if hidden || !client_added {
                    continue;
                }
                let detail = state.db.engine_library_get_item("usenet", &id).await.ok().flatten();
                let sz = detail.as_ref().map(|d| d.3).unwrap_or(0);
                let cat_s = cat.unwrap_or_else(|| "*".to_string());
                let storage = if cat_s == "*" || cat_s.is_empty() {
                    format!("/usenet/completed/{name}")
                } else {
                    format!("/usenet/completed/{cat_s}/{name}")
                };
                slots.push(json!({
                    "nzo_id": format!("SABnzbd_nzo_{id}"),
                    "name": name,
                    "nzb_name": format!("{name}.nzb"),
                    "category": cat_s,
                    "status": "Completed",
                    "bytes": sz,
                    "size": format!("{} MB", sz / (1024 * 1024)),
                    "storage": storage,
                    "completed": added_at / 1000,
                    "fail_message": "",
                }));
            }
            (
                StatusCode::OK,
                Json(json!({
                    "history": {
                        "noofslots": slots.len(),
                        "slots": slots,
                    }
                })),
            )
                .into_response()
        }
        "get_files" => {
            let id_raw = q.value.as_deref().unwrap_or("");
            let id = id_raw.strip_prefix("SABnzbd_nzo_").unwrap_or(id_raw);
            let files = state
                .db
                .engine_library_get_files("usenet", id)
                .await
                .unwrap_or_default();
            let arr: Vec<Value> = files
                .into_iter()
                .map(|(idx, _, name, size, _, _)| {
                    json!({
                        "nzf_id": idx.to_string(),
                        "filename": name,
                        "bytes": size,
                        "status": "finished",
                    })
                })
                .collect();
            (StatusCode::OK, Json(json!({ "files": arr }))).into_response()
        }
        "warnings" => (StatusCode::OK, Json(json!({ "warnings": [] }))).into_response(),
        "status" | "fullstatus" | "server_stats" => (
            StatusCode::OK,
            Json(json!({
                "status": {
                    "paused": false,
                    "uptime": "1h",
                    "version": "4.3.0",
                }
            })),
        )
            .into_response(),
        _ => (StatusCode::OK, Json(json!({ "status": true }))).into_response(),
    }
}

pub fn qbittorrent_router() -> Router<AppState> {
    Router::new()
        .route("/api/v2/auth/login", post(qbt_login).get(qbt_login))
        .route("/api/v2/app/version", get(|| async { (StatusCode::OK, "v4.6.5") }))
        .route("/api/v2/app/webapiVersion", get(|| async { (StatusCode::OK, "2.9.3") }))
        .route("/api/v2/app/preferences", get(qbt_prefs))
        .route("/api/v2/torrents/info", get(qbt_torrents_info))
        .route("/api/v2/torrents/files", get(qbt_torrents_files))
        .route("/api/v2/torrents/properties", get(qbt_torrents_props))
        .route("/api/v2/torrents/add", post(qbt_torrents_add))
        .route("/api/v2/torrents/delete", post(qbt_torrents_delete).get(qbt_torrents_delete))
        .route("/api/v2/torrents/pause", post(qbt_noop_ok))
        .route("/api/v2/torrents/resume", post(qbt_noop_ok))
        .route("/api/v2/torrents/categories", get(qbt_categories))
        .route("/api/v2/torrents/createCategory", post(qbt_noop_ok))
        .route("/api/v2/sync/maindata", get(qbt_maindata))
}

async fn qbt_noop_ok() -> impl IntoResponse {
    (StatusCode::OK, "Ok.")
}

async fn qbt_login(body: Bytes) -> Response {
    let text = String::from_utf8_lossy(&body);
    let mut username = String::new();
    let mut password = String::new();
    for (k, v) in url::form_urlencoded::parse(text.as_bytes()) {
        if k == "username" {
            username = v.into_owned();
        } else if k == "password" {
            password = v.into_owned();
        }
    }
    if !username.is_empty() {
        let token = format!("{username}:{password}");
        if let AuthTokenCheck::Err { .. } = check_auth_token(Some(&token), Some(Permission::Qbittorrent)) {
            return (StatusCode::OK, "Fails.").into_response();
        }
    }
    (
        StatusCode::OK,
        [(header::SET_COOKIE, "SID=aiostreams-qbt; Path=/; HttpOnly")],
        "Ok.",
    )
        .into_response()
}

async fn qbt_prefs() -> impl IntoResponse {
    Json(json!({
        "save_path": "/torrents/completed",
        "temp_path_enabled": false,
        "max_ratio_enabled": false,
        "max_seeding_time_enabled": false,
    }))
}

async fn qbt_categories() -> impl IntoResponse {
    Json(json!({
        "tv-sonarr": { "name": "tv-sonarr", "savePath": "/torrents/completed/tv-sonarr" },
        "radarr": { "name": "radarr", "savePath": "/torrents/completed/radarr" },
        "movies": { "name": "movies", "savePath": "/torrents/completed/movies" },
        "tv": { "name": "tv", "savePath": "/torrents/completed/tv" },
    }))
}

#[derive(Debug, Deserialize)]
struct QbtQuery {
    category: Option<String>,
    hashes: Option<String>,
    hash: Option<String>,
    urls: Option<String>,
}

async fn qbt_torrents_info(
    State(state): State<AppState>,
    Query(q): Query<QbtQuery>,
) -> impl IntoResponse {
    let jobs = state
        .db
        .engine_library_share_jobs("torrent")
        .await
        .unwrap_or_default();
    let filter_hashes: Vec<String> = q
        .hashes
        .as_deref()
        .map(|s| s.split('|').map(|h| h.to_ascii_lowercase()).collect())
        .unwrap_or_default();
    let mut out = Vec::new();
    for (id, name, cat, _client, hidden, added_at) in jobs {
        if hidden {
            continue;
        }
        if !filter_hashes.is_empty() && !filter_hashes.contains(&id.to_ascii_lowercase()) {
            continue;
        }
        if let Some(ref cf) = q.category {
            if cat.as_deref().unwrap_or("") != cf.as_str() {
                continue;
            }
        }
        let detail = state.db.engine_library_get_item("torrent", &id).await.ok().flatten();
        let sz = detail.as_ref().map(|d| d.3).unwrap_or(0);
        let cat_s = cat.unwrap_or_default();
        let save_path = if cat_s.is_empty() {
            "/torrents/completed".to_string()
        } else {
            format!("/torrents/completed/{cat_s}")
        };
        out.push(json!({
            "hash": id,
            "name": name,
            "size": sz,
            "total_size": sz,
            "progress": 1.0,
            "dlspeed": 0,
            "upspeed": 0,
            "state": "uploading",
            "category": cat_s,
            "save_path": save_path,
            "content_path": format!("{save_path}/{name}"),
            "added_on": added_at / 1000,
            "completion_on": added_at / 1000,
            "eta": 0,
            "ratio": 1.0,
        }));
    }
    Json(Value::Array(out))
}

async fn qbt_torrents_files(
    State(state): State<AppState>,
    Query(q): Query<QbtQuery>,
) -> impl IntoResponse {
    let hash = q.hash.as_deref().unwrap_or("");
    let files = state
        .db
        .engine_library_get_files("torrent", hash)
        .await
        .unwrap_or_default();
    let arr: Vec<Value> = files
        .into_iter()
        .map(|(idx, path, _name, sz, _, _)| {
            json!({
                "index": idx,
                "name": path,
                "size": sz,
                "progress": 1.0,
                "priority": 1,
                "is_seed": true,
            })
        })
        .collect();
    Json(Value::Array(arr))
}

async fn qbt_torrents_props(
    State(state): State<AppState>,
    Query(q): Query<QbtQuery>,
) -> impl IntoResponse {
    let hash = q.hash.as_deref().unwrap_or("");
    let detail = state
        .db
        .engine_library_get_item("torrent", hash)
        .await
        .ok()
        .flatten();
    let sz = detail.as_ref().map(|d| d.3).unwrap_or(0);
    let added = detail.as_ref().map(|d| d.6 / 1000).unwrap_or(0);
    Json(json!({
        "save_path": "/torrents/completed",
        "creation_date": added,
        "piece_size": 1048576,
        "total_size": sz,
        "addition_date": added,
        "completion_date": added,
        "share_ratio": 1.0,
    }))
}

async fn qbt_torrents_add(
    State(state): State<AppState>,
    Query(q): Query<QbtQuery>,
    body: Bytes,
) -> impl IntoResponse {
    let mut urls = q.urls.clone().unwrap_or_default();
    let mut category = q.category.clone();
    let raw_str = String::from_utf8_lossy(&body);
    if urls.is_empty() && raw_str.contains("urls=") {
        for (k, v) in url::form_urlencoded::parse(&body) {
            if k == "urls" {
                urls = v.into_owned();
            } else if k == "category" && !v.is_empty() {
                category = Some(v.into_owned());
            }
        }
    }
    let cat_ref = category.as_deref().filter(|s| !s.is_empty());

    let mut added = 0usize;
    for line in urls.lines().map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((hash, dn)) = parse_magnet_uri(line) {
            let name = dn.unwrap_or_else(|| hash.clone());
            let rk = format!("btih:{hash}");
            let trackers = parse_magnet_trackers(line);
            let meta_json = (!trackers.is_empty())
                .then(|| {
                    serde_json::to_string(&TorrentStreamMeta {
                        info_hash: hash.clone(),
                        piece_length: 0,
                        file_offset: 0,
                        file_size: 0,
                        trackers,
                        pieces_hex: String::new(),
                    })
                    .ok()
                })
                .flatten();
            let files = meta_json
                .map(|mj| vec![(name.clone(), name.clone(), 0, None, Some(mj))])
                .unwrap_or_default();
            let _ = state
                .db
                .engine_library_upsert(
                    "torrent",
                    &hash,
                    &name,
                    cat_ref,
                    "arr",
                    "ready",
                    None,
                    Some(&rk),
                    None,
                    Some(line),
                    false,
                    false,
                    true,
                    0,
                    files,
                )
                .await;
            added += 1;
        }
    }

    if added == 0 && !body.is_empty() {
        if let Ok(parsed) = parse_torrent_bytes(&body) {
            let rk = format!("btih:{}", parsed.info_hash);
            let mag = format!("magnet:?xt=urn:btih:{}", parsed.info_hash);
            let info_hash = parsed.info_hash.clone();
            let piece_length = parsed.piece_length;
            let pieces_hex = parsed.pieces_hex.clone();
            let trackers = parsed.trackers.clone();
            let files: Vec<_> = parsed
                .files
                .into_iter()
                .map(|f| {
                    let meta_json = serde_json::to_string(&TorrentStreamMeta {
                        info_hash: info_hash.clone(),
                        piece_length,
                        file_offset: f.offset,
                        file_size: f.size,
                        trackers: trackers.clone(),
                        pieces_hex: pieces_hex.clone(),
                    })
                    .ok();
                    (f.path, f.name, f.size, None, meta_json)
                })
                .collect();
            let _ = state
                .db
                .engine_library_upsert(
                    "torrent",
                    &parsed.info_hash,
                    &parsed.name,
                    cat_ref,
                    "arr",
                    "ready",
                    None,
                    Some(&rk),
                    None,
                    Some(&mag),
                    parsed.is_private,
                    false,
                    true,
                    parsed.total_bytes,
                    files,
                )
                .await;
            added += 1;
        }
    }
    if added > 0 {
        (StatusCode::OK, "Ok.")
    } else {
        (StatusCode::BAD_REQUEST, "Fails.")
    }
}

async fn qbt_torrents_delete(
    State(state): State<AppState>,
    Query(q): Query<QbtQuery>,
    body: Bytes,
) -> impl IntoResponse {
    let mut hashes_raw = q.hashes.unwrap_or_default();
    if hashes_raw.is_empty() {
        for (k, v) in url::form_urlencoded::parse(&body) {
            if k == "hashes" {
                hashes_raw = v.into_owned();
            }
        }
    }
    for h in hashes_raw.split('|').map(str::trim).filter(|s| !s.is_empty()) {
        let _ = state.db.engine_library_hide("torrent", h).await;
    }
    (StatusCode::OK, "Ok.")
}

async fn qbt_maindata(State(state): State<AppState>) -> impl IntoResponse {
    let jobs = state
        .db
        .engine_library_share_jobs("torrent")
        .await
        .unwrap_or_default();
    let mut torrents = serde_json::Map::new();
    for (id, name, cat, _client, hidden, added_at) in jobs {
        if hidden {
            continue;
        }
        torrents.insert(
            id,
            json!({
                "name": name,
                "category": cat.unwrap_or_default(),
                "progress": 1.0,
                "state": "uploading",
                "added_on": added_at / 1000,
            }),
        );
    }
    Json(json!({
        "rid": Utc::now().timestamp(),
        "full_update": true,
        "torrents": torrents,
        "categories": {},
    }))
}

pub fn usenet_api_router() -> Router<AppState> {
    Router::new()
        .route("/status", get(|| async { ApiResponse::ok(json!({ "enabled": true })) }))
        .route("/stream/{token}", get(serve_engine_stream_bare))
        .route("/stream/{token}/{filename}", get(serve_engine_stream))
}

pub fn engine_api_router() -> Router<AppState> {
    Router::new()
        .route("/status", get(|| async { ApiResponse::ok(json!({ "running": true })) }))
        .route("/stream/{token}", get(serve_engine_stream_bare))
        .route("/stream/{token}/{filename}", get(serve_engine_stream))
        .route("/archive/{token}", get(serve_engine_archive_bare))
        .route("/archive/{token}/{filename}", get(serve_engine_archive))
}

async fn serve_engine_stream_bare(
    state: State<AppState>,
    Path(token): Path<String>,
    headers: HeaderMap,
) -> Response {
    serve_engine_stream(state, Path((token, "stream.mkv".to_string())), headers).await
}

fn parse_byte_range(headers: &HeaderMap, total_size: u64, default_chunk: u64) -> Option<(u64, u64, bool)> {
    if total_size == 0 {
        return None;
    }
    if let Some(raw) = headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
        let spec = raw.trim().strip_prefix("bytes=")?;
        let (s_str, e_str) = spec.split_once('-')?;
        let start = s_str.trim().parse::<u64>().ok()?;
        if start >= total_size {
            return None;
        }
        let requested_end = e_str
            .trim()
            .parse::<u64>()
            .unwrap_or_else(|_| start.saturating_add(default_chunk.saturating_sub(1)));
        let clamped_end = requested_end
            .min(total_size - 1)
            .min(start.saturating_add(8 * 1024 * 1024 - 1));
        return Some((start, clamped_end.max(start), true));
    }
    let end = total_size.min(default_chunk) - 1;
    Some((0, end, end + 1 < total_size))
}

pub(crate) async fn stream_library_file(
    state: &AppState,
    token: &str,
    headers: &HeaderMap,
) -> Response {
    let parts: Vec<&str> = token.splitn(3, ':').collect();
    if parts.len() < 2 {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Stream token not found" })),
        )
            .into_response();
    }
    let kind = parts[0];
    let id = parts[1];
    let idx: i64 = parts.get(2).and_then(|s| s.parse().ok()).unwrap_or(0);
    let Ok(files) = state.db.engine_library_get_files(kind, id).await else {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    };
    let Some((_, _, fname, fsz, murl, segs_json)) = files
        .into_iter()
        .find(|(fidx, _, _, _, _, _)| *fidx == idx)
    else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "Stream file not found" })),
        )
            .into_response();
    };

    if let Some(url) = murl {
        let mut req = state.http.get(&url);
        if let Some(r) = headers.get(header::RANGE) {
            req = req.header(header::RANGE, r);
        }
        if let Ok(up) = req.send().await {
            let st = StatusCode::from_u16(up.status().as_u16()).unwrap_or(StatusCode::OK);
            let mut builder = Response::builder().status(st);
            for h in [
                header::CONTENT_TYPE,
                header::CONTENT_LENGTH,
                header::CONTENT_RANGE,
                header::ACCEPT_RANGES,
            ] {
                if let Some(v) = up.headers().get(&h) {
                    builder = builder.header(&h, v);
                }
            }
            return builder
                .body(Body::from_stream(up.bytes_stream()))
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
        }
    }

    if let Some(ref sjson) = segs_json {
        if kind == "usenet" {
            if let Ok(segments) = serde_json::from_str::<Vec<NzbSegment>>(sjson) {
                let total_bytes: u64 = if fsz > 0 {
                    fsz
                } else {
                    segments.iter().map(|s| s.bytes).sum()
                };
                let providers = state
                    .db
                    .get_kv_json("usenet", "providers")
                    .await
                    .ok()
                    .flatten()
                    .and_then(|v| v.as_array().cloned())
                    .unwrap_or_default();
                let Some((start, end, partial)) =
                    parse_byte_range(headers, total_bytes, 4 * 1024 * 1024)
                else {
                    return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
                };
                match fetch_nzb_range(&segments, &providers, start, end).await {
                    Ok(chunk) => {
                        let actual_end = start + chunk.len().saturating_sub(1) as u64;
                        let st = if partial {
                            StatusCode::PARTIAL_CONTENT
                        } else {
                            StatusCode::OK
                        };
                        return Response::builder()
                            .status(st)
                            .header(header::CONTENT_TYPE, "application/octet-stream")
                            .header(header::ACCEPT_RANGES, "bytes")
                            .header(header::CONTENT_LENGTH, chunk.len().to_string())
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{actual_end}/{total_bytes}"),
                            )
                            .body(Body::from(chunk))
                            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
                    }
                    Err(e) => {
                        return (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response();
                    }
                }
            }
        } else if kind == "torrent" {
            if let Ok(meta) = serde_json::from_str::<TorrentStreamMeta>(sjson) {
                let total_bytes = if fsz > 0 { fsz } else { meta.file_size };
                let Some((start, end, partial)) =
                    parse_byte_range(headers, total_bytes, meta.piece_length.max(2 * 1024 * 1024))
                else {
                    return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
                };
                match fetch_torrent_range(&state.http, &meta, start, end).await {
                    Ok(chunk) => {
                        let actual_end = start + chunk.len().saturating_sub(1) as u64;
                        let st = if partial {
                            StatusCode::PARTIAL_CONTENT
                        } else {
                            StatusCode::OK
                        };
                        return Response::builder()
                            .status(st)
                            .header(header::CONTENT_TYPE, "application/octet-stream")
                            .header(header::ACCEPT_RANGES, "bytes")
                            .header(header::CONTENT_LENGTH, chunk.len().to_string())
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{actual_end}/{total_bytes}"),
                            )
                            .body(Body::from(chunk))
                            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
                    }
                    Err(e) => {
                        return (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response();
                    }
                }
            }
        }
    }

    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": format!("No stream source available for {fname} ({fsz} bytes)") })),
    )
        .into_response()
}

async fn serve_engine_stream(
    State(state): State<AppState>,
    Path((token, _filename)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    stream_library_file(&state, &token, &headers).await
}

pub fn build_ustar_header(name: &str, size: u64, mtime_secs: u64) -> [u8; 512] {
    let mut hdr = [0u8; 512];
    let name_bytes = name.as_bytes();
    let copy_len = name_bytes.len().min(100);
    hdr[..copy_len].copy_from_slice(&name_bytes[..copy_len]);
    hdr[100..108].copy_from_slice(b"0000644\0");
    hdr[108..116].copy_from_slice(b"0000000\0");
    hdr[116..124].copy_from_slice(b"0000000\0");
    let sz_oct = format!("{size:011o}\0");
    hdr[124..136].copy_from_slice(sz_oct.as_bytes());
    let mt_oct = format!("{mtime_secs:011o}\0");
    hdr[136..148].copy_from_slice(mt_oct.as_bytes());
    hdr[148..156].copy_from_slice(b"        ");
    hdr[156] = b'0';
    hdr[257..263].copy_from_slice(b"ustar\0");
    hdr[263..265].copy_from_slice(b"00");
    let cksum: u32 = hdr.iter().map(|&b| b as u32).sum();
    let ck_oct = format!("{cksum:06o}\0 ");
    hdr[148..156].copy_from_slice(ck_oct.as_bytes());
    hdr
}

async fn serve_engine_archive_bare(
    state: State<AppState>,
    Path(token): Path<String>,
) -> Response {
    serve_engine_archive(state, Path((token, "archive.tar".to_string()))).await
}

async fn serve_engine_archive(
    State(state): State<AppState>,
    Path((token, _filename)): Path<(String, String)>,
) -> Response {
    let Some((kind, id)) = token.split_once(':') else {
        return (StatusCode::NOT_FOUND, "Archive not found").into_response();
    };
    let Ok(Some((name, _, _, _, _, _, added_at))) = state.db.engine_library_get_item(kind, id).await else {
        return (StatusCode::NOT_FOUND, "Archive not found").into_response();
    };
    let files = state
        .db
        .engine_library_get_files(kind, id)
        .await
        .unwrap_or_default();
    let mut tar_bytes = Vec::new();
    let mtime = (added_at.max(0) / 1000) as u64;
    for (_, path, fname, _, murl, _) in files {
        let mut content = Vec::new();
        if let Some(url) = murl {
            if let Ok(resp) = state
                .http
                .get(&url)
                .timeout(std::time::Duration::from_secs(30))
                .send()
                .await
            {
                if let Ok(b) = resp.bytes().await {
                    content = b.to_vec();
                }
            }
        }
        let entry_name = if path.is_empty() { fname } else { path };
        let hdr = build_ustar_header(&entry_name, content.len() as u64, mtime);
        tar_bytes.extend_from_slice(&hdr);
        tar_bytes.extend_from_slice(&content);
        let rem = content.len() % 512;
        if rem != 0 {
            tar_bytes.resize(tar_bytes.len() + (512 - rem), 0);
        }
    }
    tar_bytes.resize(tar_bytes.len() + 1024, 0);
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/x-tar".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{name}.tar\""),
            ),
        ],
        tar_bytes,
    )
        .into_response()
}
