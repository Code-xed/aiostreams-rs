use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, patch, post};
use axum::{Json, Router};
use chrono::Utc;
use futures::stream::{self, Stream};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use aiostreams_core::config::GLOBAL_CONFIG;
use aiostreams_core::crypto::generate_uuid;
use aiostreams_core::media_info::{
    configured_backfill_sources, configured_ffprobe_path, configured_probe_enabled,
    configured_probe_on, configured_store_probes, ffprobe_version, ProbeRequest,
    MEDIA_INFO_PROBER,
};
use aiostreams_core::telemetry::{
    LogQuery, LogRecord, StreamBanRecord, LOG_RING, STREAM_TRACKER, SYSTEM_METRICS, TASK_MANAGER,
};
use aiostreams_core::{ApiError, ErrorCode, Permission};

use crate::auth_middleware::require_permission_api;
use crate::state::{ApiResponse, AppState, ServerError};

static LAST_CACHE_SCAN_MS: AtomicI64 = AtomicI64::new(0);

async fn require_admin_mw(req: Request, next: Next) -> Response {
    match require_permission_api(req.headers(), Permission::Admin) {
        Ok(_) => next.run(req).await,
        Err(err) => err.into_response(),
    }
}

pub fn router() -> Router<AppState> {
    Router::new()
        // Logs
        .route("/logs", get(get_logs))
        .route("/logs/stream", get(stream_logs))
        .route("/logs/export", get(export_logs))
        .route("/logs/clear", post(clear_logs))
        // Analytics
        .route("/analytics/overview", get(analytics_overview))
        .route("/analytics/users", get(analytics_users))
        .route("/analytics/users/{uuid_hash}", get(analytics_user_activity))
        .route("/analytics/requests", get(analytics_requests))
        .route("/analytics/addons", get(analytics_addons))
        .route("/analytics/features", get(analytics_features))
        // System & lifecycle
        .route("/system", get(get_system))
        .route("/system/stream", get(stream_system))
        .route("/system/stop", post(system_stop))
        // Users browser
        .route("/users", get(list_users).delete(bulk_delete_users))
        .route("/users/{uuid}", get(get_user).delete(delete_user))
        // Tasks
        .route("/tasks", get(list_tasks))
        .route("/tasks/{id}/run", post(run_task))
        // Cache
        .route("/cache", get(describe_cache))
        .route("/cache/scan", post(scan_cache))
        .route("/cache/clear", post(clear_cache))
        // Settings
        .route("/settings", get(get_settings).patch(patch_settings))
        .route("/settings/reset", post(reset_settings))
        .route("/settings/import/env", post(import_env_settings))
        .route("/settings/import/json", post(import_json_settings))
        .route("/settings/export", get(export_settings))
        // Streams
        .route("/streams/live", get(streams_live))
        .route("/streams/live/stream", get(streams_live_sse))
        .route(
            "/streams/history",
            get(streams_history).delete(delete_streams_history),
        )
        .route("/streams/bandwidth", get(streams_bandwidth))
        .route("/streams/sessions/{id}", delete(stop_stream_session))
        .route("/streams/users/{username}/kill", post(kill_user_streams))
        .route("/streams/bans", get(list_bans).post(create_ban))
        .route("/streams/bans/{id}", delete(lift_ban))
        // Reports
        .route("/reports", get(list_reports).delete(delete_reports))
        .route(
            "/reports/{code}",
            get(get_report).delete(delete_single_report),
        )
        // Blocklist
        .route("/blocklist", get(blocklist_snapshot))
        .route("/blocklist/settings", patch(blocklist_patch_settings))
        .route(
            "/blocklist/entries",
            get(blocklist_entries).delete(blocklist_delete_entries),
        )
        .route("/blocklist/sources/remote", post(blocklist_add_remote))
        .route("/blocklist/sources", patch(blocklist_patch_source))
        .route("/blocklist/sources/remove", post(blocklist_remove_source))
        .route("/blocklist/sources/clear", post(blocklist_clear_source))
        .route("/blocklist/sources/refresh", post(blocklist_refresh_sources))
        .route("/blocklist/targets", post(blocklist_create_target))
        .route(
            "/blocklist/targets/{id}",
            patch(blocklist_patch_target).delete(blocklist_delete_target),
        )
        .route("/blocklist/targets/{id}/publish", post(blocklist_publish_target))
        .route("/blocklist/export", get(blocklist_export))
        .route("/blocklist/mark", post(blocklist_mark))
        .route("/blocklist/unmark", post(blocklist_unmark))
        .route(
            "/blocklist/overrides",
            get(blocklist_overrides).delete(blocklist_delete_override),
        )
        // Arr (Sonarr / Radarr)
        .route(
            "/arr/instances",
            get(arr_get_instances).put(arr_put_instances),
        )
        .route("/arr/instances/test", post(arr_test_instance))
        .route(
            "/arr/queue-rules",
            get(arr_get_queue_rules).put(arr_put_queue_rules),
        )
        .route("/arr/repairs/run", post(arr_run_repairs))
        // Engine, Usenet, Torrents, Media-Info, Shares
        .route("/engine/status", get(engine_status))
        .route("/engine/library", get(engine_library))
        .route("/engine/library/stream", get(engine_library_stream))
        .route("/engine/library/{kind}/{id}/protect", post(engine_protect))
        .route("/engine/library/{kind}/{id}/archive", get(engine_archive))
        .route("/usenet/stats", get(usenet_stats))
        .route("/usenet/stats/reset", post(usenet_reset))
        .route("/usenet/live", get(usenet_live))
        .route("/usenet/live/stream", get(usenet_live_sse))
        .route(
            "/usenet/providers",
            get(usenet_get_providers).put(usenet_put_providers),
        )
        .route("/usenet/providers/test", post(usenet_test_provider))
        .route("/usenet/providers/{id}/speedtest", post(usenet_speedtest_provider))
        .route("/usenet/library", post(usenet_library_add).delete(usenet_library_clear))
        .route("/usenet/library/{hash}/files", get(usenet_library_files))
        .route("/usenet/library/{hash}", delete(usenet_library_delete))
        .route("/torrents", get(torrents_overview).post(torrents_add).delete(torrents_clear))
        .route("/torrents/live", get(torrents_live))
        .route("/torrents/activity", get(torrents_activity))
        .route("/torrents/requeue", post(torrents_requeue))
        .route("/torrents/{hash}", get(torrents_item_get).delete(torrents_item_delete))
        .route("/torrents/{hash}/keep", post(torrents_item_keep))
        .route("/torrents/{hash}/repair", post(torrents_item_repair))
        .route("/media-info", get(media_info_summary))
        .route("/media-info/live", get(media_info_live))
        .route("/media-info/live/stream", get(media_info_live_sse))
        .route("/media-info/probes", get(media_info_probes))
        .route("/media-info/files", get(media_info_files))
        .route("/media-info/probe", post(media_info_run_probe))
        .route("/media-info/share-stored", post(media_info_share))
        .route("/media-info/jobs/{id}/cancel", post(media_info_job_cancel))
        .route("/shares/fuse/status", get(fuse_status))
        .route("/shares/fuse/mount", post(fuse_status))
        .route("/shares/fuse/unmount", post(fuse_status))
        .layer(middleware::from_fn(require_admin_mw))
}

// ============================================================================
// Logs
// ============================================================================

#[derive(Debug, Deserialize)]
struct LogsQueryParams {
    q: Option<String>,
    regex: Option<String>,
    level: Option<String>,
    module: Option<String>,
    since: Option<u64>,
    until: Option<u64>,
    limit: Option<usize>,
    order: Option<String>,
    format: Option<String>,
}

fn parse_csv_opt(raw: Option<String>) -> Option<Vec<String>> {
    raw.map(|s| {
        s.split(',')
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty())
            .collect::<Vec<_>>()
    })
    .filter(|v| !v.is_empty())
}

fn to_log_query(p: &LogsQueryParams, default_desc: bool) -> LogQuery {
    LogQuery {
        q: p.q.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string),
        regex: p.regex.as_deref() == Some("true"),
        levels: parse_csv_opt(p.level.clone()),
        modules: parse_csv_opt(p.module.clone()),
        since: p.since,
        until: p.until,
        limit: p.limit,
        descending: match p.order.as_deref() {
            Some("asc") => false,
            Some("desc") => true,
            _ => default_desc,
        },
    }
}

async fn get_logs(Query(params): Query<LogsQueryParams>) -> impl IntoResponse {
    let q = to_log_query(&params, true);
    let res = LOG_RING.query(&q);
    ApiResponse::ok(res)
}

async fn stream_logs(
    headers: HeaderMap,
    Query(params): Query<LogsQueryParams>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let mut q = to_log_query(&params, false);
    if let Some(last_id) = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
    {
        q.since = Some(last_id);
    }

    let backfill = LOG_RING.query(&q);
    let mut last_seq = backfill.next_seq;
    let rx = LOG_RING.sender.subscribe();
    let prepared = aiostreams_core::telemetry::LogRingBuffer::prepare_filter(LogQuery {
        since: None,
        ..q
    });

    let init_stream = stream::iter(backfill.logs.into_iter().map(|rec| {
        Ok(Event::default()
            .id(rec.seq.to_string())
            .data(rec.line))
    }));

    let live_stream = async_stream_from_broadcast(rx, move |rec| {
        if rec.seq <= last_seq {
            return None;
        }
        last_seq = rec.seq;
        if aiostreams_core::telemetry::LogRingBuffer::matches_prepared(&rec, &prepared) {
            Some(
                Event::default()
                    .id(rec.seq.to_string())
                    .data(rec.line),
            )
        } else {
            None
        }
    });

    let combined = init_stream.chain(live_stream);
    Sse::new(combined).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("hb"),
    )
}

fn async_stream_from_broadcast<F>(
    rx: tokio::sync::broadcast::Receiver<LogRecord>,
    mapper: F,
) -> impl Stream<Item = Result<Event, Infallible>>
where
    F: FnMut(LogRecord) -> Option<Event> + Send + 'static,
{
    stream::unfold((rx, mapper), |(mut rx, mut mapper)| async move {
        loop {
            match rx.recv().await {
                Ok(rec) => {
                    if let Some(ev) = mapper(rec) {
                        return Some((Ok(ev), (rx, mapper)));
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
            }
        }
    })
}

async fn export_logs(Query(params): Query<LogsQueryParams>) -> Response {
    let q = to_log_query(&params, false);
    let res = LOG_RING.query(&q);
    let is_json = params.format.as_deref() == Some("json");
    let stamp = Utc::now().format("%Y-%m-%dT%H-%M-%SZ");
    let ext = if is_json { "json" } else { "log" };
    let ct = if is_json {
        "application/x-ndjson"
    } else {
        "text/plain; charset=utf-8"
    };
    let body = res
        .logs
        .into_iter()
        .map(|r| r.line)
        .collect::<Vec<_>>()
        .join("\n");
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, ct.to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"aiostreams-{stamp}.{ext}\""),
            ),
        ],
        body,
    )
        .into_response()
}

#[derive(Debug, Deserialize)]
struct ConfirmBody {
    confirm: Option<Value>,
}

async fn clear_logs(Json(body): Json<ConfirmBody>) -> Result<impl IntoResponse, ServerError> {
    if body.confirm != Some(Value::Bool(true)) {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "Clearing logs is destructive and requires confirmation.",
        )));
    }
    LOG_RING.clear();
    tracing::warn!("Log ring buffer cleared from dashboard");
    Ok(ApiResponse::ok(json!({ "cleared": true })))
}

// ============================================================================
// System Metrics & Lifecycle
// ============================================================================

async fn get_system() -> impl IntoResponse {
    let mut val = serde_json::to_value(SYSTEM_METRICS.snapshot()).unwrap_or_else(|_| json!({}));
    if let Some(obj) = val.as_object_mut() {
        obj.insert(
            "history".to_string(),
            serde_json::to_value(SYSTEM_METRICS.history()).unwrap_or_else(|_| json!([])),
        );
        obj.insert(
            "lifecycleEnabled".to_string(),
            json!(GLOBAL_CONFIG.system_lifecycle_enabled),
        );
    }
    ApiResponse::ok(val)
}

async fn stream_system() -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let initial = Event::default().data(
        serde_json::to_string(&SYSTEM_METRICS.snapshot()).unwrap_or_else(|_| "{}".to_string()),
    );
    let interval = tokio::time::interval(Duration::from_secs(5));
    let ticks = stream::unfold(interval, |mut iv| async move {
        iv.tick().await;
        let payload =
            serde_json::to_string(&SYSTEM_METRICS.snapshot()).unwrap_or_else(|_| "{}".to_string());
        Some((Ok(Event::default().data(payload)), iv))
    });
    use futures::StreamExt;
    let combined = stream::once(async move { Ok(initial) }).chain(ticks);
    Sse::new(combined).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("hb"),
    )
}

async fn system_stop(Json(body): Json<ConfirmBody>) -> Result<impl IntoResponse, ServerError> {
    if !GLOBAL_CONFIG.system_lifecycle_enabled {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::Forbidden,
            "System lifecycle is disabled. Set SYSTEM_LIFECYCLE_ENABLED=true to allow this.",
        )));
    }
    if body.confirm.as_ref().and_then(|v| v.as_str()) != Some("STOP") {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "Type STOP to confirm.",
        )));
    }
    tracing::warn!("Lifecycle stop requested from dashboard");
    tokio::spawn(async {
        tokio::time::sleep(Duration::from_millis(250)).await;
        std::process::exit(0);
    });
    Ok(ApiResponse::ok(json!({ "action": "stop", "accepted": true })))
}

// ============================================================================
// Analytics
// ============================================================================

#[derive(Debug, Deserialize)]
struct RangeQuery {
    range: Option<String>,
}

fn norm_range(r: Option<&str>) -> &str {
    match r {
        Some("24h" | "7d" | "30d" | "all") => r.unwrap(),
        _ => "7d",
    }
}

async fn analytics_overview(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    Ok(ApiResponse::ok(state.db.analytics_overview().await?))
}

async fn analytics_users(
    State(state): State<AppState>,
    Query(q): Query<RangeQuery>,
) -> Result<impl IntoResponse, ServerError> {
    Ok(ApiResponse::ok(
        state.db.analytics_users(norm_range(q.range.as_deref())).await?,
    ))
}

async fn analytics_user_activity(
    State(state): State<AppState>,
    Path(uuid_hash): Path<String>,
    Query(q): Query<RangeQuery>,
) -> Result<impl IntoResponse, ServerError> {
    Ok(ApiResponse::ok(
        state
            .db
            .analytics_user_activity(&uuid_hash, norm_range(q.range.as_deref()))
            .await?,
    ))
}

async fn analytics_requests(
    State(state): State<AppState>,
    Query(q): Query<RangeQuery>,
) -> Result<impl IntoResponse, ServerError> {
    Ok(ApiResponse::ok(
        state
            .db
            .analytics_requests(norm_range(q.range.as_deref()))
            .await?,
    ))
}

async fn analytics_addons(
    State(state): State<AppState>,
    Query(q): Query<RangeQuery>,
) -> Result<impl IntoResponse, ServerError> {
    Ok(ApiResponse::ok(
        state
            .db
            .analytics_addons(norm_range(q.range.as_deref()))
            .await?,
    ))
}

async fn analytics_features(
    State(state): State<AppState>,
    Query(q): Query<RangeQuery>,
) -> Result<impl IntoResponse, ServerError> {
    Ok(ApiResponse::ok(
        state
            .db
            .analytics_features(norm_range(q.range.as_deref()))
            .await?,
    ))
}

// ============================================================================
// Admin Users Browser
// ============================================================================

#[derive(Debug, Deserialize)]
struct UsersListQuery {
    page: Option<usize>,
    limit: Option<usize>,
    q: Option<String>,
    sort: Option<String>,
    dir: Option<String>,
}

async fn list_users(
    State(state): State<AppState>,
    Query(q): Query<UsersListQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let data = state
        .db
        .admin_list_users(
            q.page.unwrap_or(1),
            q.limit.unwrap_or(25),
            q.q.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()),
            q.sort.as_deref().unwrap_or("created_at"),
            q.dir.as_deref().unwrap_or("desc"),
        )
        .await?;
    Ok(ApiResponse::ok(data))
}

async fn get_user(
    State(state): State<AppState>,
    Path(uuid): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let Some(data) = state.db.admin_get_user(&uuid).await? else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "User not found",
        )));
    };
    Ok(ApiResponse::ok(data))
}

async fn delete_user(
    State(state): State<AppState>,
    Path(uuid): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    if !state.db.admin_delete_user(&uuid).await? {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "User not found",
        )));
    }
    tracing::warn!(uuid = %uuid, "User config deleted from dashboard");
    Ok(ApiResponse::ok(json!({ "deleted": true })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BulkDeleteUsersBody {
    uuids: Option<Vec<String>>,
    all_matching: Option<bool>,
    q: Option<String>,
}

async fn bulk_delete_users(
    State(state): State<AppState>,
    Json(body): Json<BulkDeleteUsersBody>,
) -> Result<impl IntoResponse, ServerError> {
    let all_matching = body.all_matching == Some(true);
    let uuids = body.uuids.unwrap_or_default();
    if !all_matching && uuids.is_empty() {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "Either uuids[] or allMatching=true must be supplied",
        )));
    }
    let deleted = state
        .db
        .admin_bulk_delete_users(
            uuids,
            all_matching,
            body.q.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()),
        )
        .await?;
    Ok(ApiResponse::ok(json!({ "deleted": deleted })))
}

// ============================================================================
// Tasks & Maintenance Execution
// ============================================================================

async fn list_tasks() -> impl IntoResponse {
    ApiResponse::ok(json!({
        "tasks": TASK_MANAGER.list(),
        "instanceId": TASK_MANAGER.instance_id,
    }))
}

pub async fn execute_task(state: &AppState, id: &str) -> Result<(bool, String, u64), ServerError> {
    match TASK_MANAGER.try_start(id) {
        Ok(false) => {
            return Err(ServerError(ApiError::with_message(
                ErrorCode::NotFound,
                "Unknown task",
            )))
        }
        Err(msg) => {
            return Err(ServerError(ApiError::with_message(
                ErrorCode::BadRequest,
                msg,
            )))
        }
        Ok(true) => {}
    }

    let started = Instant::now();
    let res: Result<String, ApiError> = match id {
        "clear-expired-cache" => state
            .db
            .clear_expired_sql_cache()
            .await
            .map(|n| format!("Removed {n} expired cache entries")),
        "clear-all-cache" => state
            .db
            .clear_sql_cache(None)
            .await
            .map(|n| format!("Cleared {n} SQLite cache entries")),
        "prune-analytics" => state
            .db
            .prune_analytics_older_than(30)
            .await
            .map(|n| format!("Pruned {n} old analytics rows")),
        "vacuum-sqlite" => state
            .db
            .optimize_sqlite()
            .await
            .map(|_| "SQLite WAL checkpoint & optimize completed".to_string()),
        "prune-stale-sessions" => state
            .db
            .prune_expired_config_sessions()
            .await
            .map(|n| format!("Removed {n} expired config sessions")),
        "refresh-blocklists" => refresh_all_blocklist_sources(state)
            .await
            .map(|(ok_cnt, err_cnt)| format!("Refreshed {ok_cnt} source(s), {err_cnt} failed")),
        _ => Ok("Done".to_string()),
    };

    let duration_ms = started.elapsed().as_millis() as u64;
    match res {
        Ok(msg) => {
            TASK_MANAGER.finish(id, true, duration_ms, None);
            Ok((true, msg, duration_ms))
        }
        Err(err) => {
            TASK_MANAGER.finish(id, false, duration_ms, Some(err.message.clone()));
            Ok((false, err.message, duration_ms))
        }
    }
}

async fn run_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<ConfirmBody>>,
) -> Result<impl IntoResponse, ServerError> {
    let Some(task) = TASK_MANAGER.get(&id) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "Unknown task",
        )));
    };
    if task.destructive
        && body.as_ref().and_then(|b| b.confirm.as_ref()) != Some(&Value::Bool(true))
    {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "This task is destructive and requires confirmation.",
        )));
    }
    let (ok, message, duration_ms) = execute_task(&state, &id).await?;
    Ok(ApiResponse::ok(json!({
        "ok": ok,
        "durationMs": duration_ms,
        "message": message,
    })))
}

// ============================================================================
// Cache Describe / Scan / Clear
// ============================================================================

async fn describe_cache(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let (items, expired, est_bytes) = state.db.cache_stats().await?;
    let instances = vec![json!({
        "name": "sqlite",
        "backend": "sql",
        "maxSize": GLOBAL_CONFIG.max_cache_size,
        "items": items,
        "estBytes": est_bytes,
        "expired": expired,
    })];
    Ok(ApiResponse::ok(json!({
        "instances": instances,
        "totals": {
            "instances": 1,
            "items": items,
            "estBytes": est_bytes,
        }
    })))
}

#[derive(Debug, Deserialize)]
struct CachePrefixBody {
    prefix: Option<String>,
    confirm: Option<bool>,
}

async fn scan_cache(
    State(state): State<AppState>,
    Json(body): Json<CachePrefixBody>,
) -> Result<impl IntoResponse, ServerError> {
    let Some(prefix) = body.prefix.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "prefix is required",
        )));
    };
    let now = Utc::now().timestamp_millis();
    let prev = LAST_CACHE_SCAN_MS.load(Ordering::Relaxed);
    if now - prev < 5000 {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::RateLimitExceeded,
            "Scans are rate-limited. Try again shortly.",
        )));
    }
    LAST_CACHE_SCAN_MS.store(now, Ordering::Relaxed);
    let count = state.db.scan_sql_cache_prefix(prefix).await?;
    Ok(ApiResponse::ok(json!({ "count": count, "capped": false })))
}

async fn clear_cache(
    State(state): State<AppState>,
    Json(body): Json<CachePrefixBody>,
) -> Result<impl IntoResponse, ServerError> {
    if body.confirm != Some(true) {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "Clearing cache is destructive and requires confirmation.",
        )));
    }
    if let Some(prefix) = body.prefix.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        state.db.clear_sql_cache(Some(prefix.to_string())).await?;
        Ok(ApiResponse::ok(json!({ "cleared": prefix })))
    } else {
        let (ok, msg, duration_ms) = execute_task(&state, "clear-all-cache").await?;
        Ok(ApiResponse::ok(json!({
            "ok": ok,
            "message": msg,
            "durationMs": duration_ms,
        })))
    }
}

// ============================================================================
// Runtime Settings Schema Editor
// ============================================================================

struct SettingDef {
    key: &'static str,
    label: &'static str,
    description: &'static str,
    env: &'static str,
    value_type: &'static str,
    ui_kind: &'static str,
    secret: bool,
    requires_restart: bool,
    default_val: Value,
    current_val: Value,
}

fn runtime_setting_defs() -> Vec<SettingDef> {
    let c = &*GLOBAL_CONFIG;
    vec![
        SettingDef {
            key: "bootstrap.baseUrl",
            label: "Base URL",
            description: "Public base URL used for generated Stremio URLs and redirects.",
            env: "BASE_URL",
            value_type: "string",
            ui_kind: "string",
            secret: false,
            requires_restart: true,
            default_val: json!("http://localhost:3000"),
            current_val: json!(c.base_url),
        },
        SettingDef {
            key: "branding.addonName",
            label: "Addon Name",
            description: "Display name for the addon manifest and web UI.",
            env: "ADDON_NAME",
            value_type: "string",
            ui_kind: "string",
            secret: false,
            requires_restart: true,
            default_val: json!("AIOStreams-RS"),
            current_val: json!(c.addon_name),
        },
        SettingDef {
            key: "branding.addonDescription",
            label: "Addon Description",
            description: "Description shown inside Stremio and the configuration UI.",
            env: "ADDON_DESCRIPTION",
            value_type: "string",
            ui_kind: "string",
            secret: false,
            requires_restart: true,
            default_val: json!("One addon for all your sources"),
            current_val: json!(c.addon_description),
        },
        SettingDef {
            key: "branding.alternateDesign",
            label: "Alternate Design",
            description: "Use alternate logo artwork.",
            env: "ALTERNATE_DESIGN",
            value_type: "boolean",
            ui_kind: "boolean",
            secret: false,
            requires_restart: true,
            default_val: json!(false),
            current_val: json!(c.alternate_design),
        },
        SettingDef {
            key: "analytics.enabled",
            label: "Instance Analytics",
            description: "Collect request, addon, and anonymized feature analytics in SQLite.",
            env: "ANALYTICS_ENABLED",
            value_type: "boolean",
            ui_kind: "boolean",
            secret: false,
            requires_restart: false,
            default_val: json!(true),
            current_val: json!(c.analytics_enabled),
        },
        SettingDef {
            key: "analytics.userAnalyticsEnabled",
            label: "Per-User Stats Tab",
            description: "Allow users to view their own per-addon breakdown on /stremio/configure.",
            env: "USER_ANALYTICS_ENABLED",
            value_type: "boolean",
            ui_kind: "boolean",
            secret: false,
            requires_restart: false,
            default_val: json!(true),
            current_val: json!(c.user_analytics_enabled),
        },
        SettingDef {
            key: "api.enableSearchApi",
            label: "Search API",
            description: "Enable /api/v1/search endpoint.",
            env: "ENABLE_SEARCH_API",
            value_type: "boolean",
            ui_kind: "boolean",
            secret: false,
            requires_restart: false,
            default_val: json!(true),
            current_val: json!(c.enable_search_api),
        },
        SettingDef {
            key: "api.enableNabApi",
            label: "Torznab & Newznab API",
            description: "Enable /api/v1/torznab and /api/v1/newznab endpoints.",
            env: "ENABLE_NAB_API",
            value_type: "boolean",
            ui_kind: "boolean",
            secret: false,
            requires_restart: false,
            default_val: json!(true),
            current_val: json!(c.enable_nab_api),
        },
        SettingDef {
            key: "cache.streamTtl",
            label: "Stream Cache TTL (s)",
            description: "Seconds to cache stream query results.",
            env: "STREAM_CACHE_TTL",
            value_type: "number",
            ui_kind: "number",
            secret: false,
            requires_restart: true,
            default_val: json!(300),
            current_val: json!(c.stream_cache_ttl_secs),
        },
        SettingDef {
            key: "metadata.tmdbApiKey",
            label: "TMDB API Key",
            description: "TMDB API key for metadata & poster lookups.",
            env: "TMDB_API_KEY",
            value_type: "string",
            ui_kind: "string",
            secret: true,
            requires_restart: true,
            default_val: json!(""),
            current_val: json!(c.tmdb_api_key.clone().unwrap_or_default()),
        },
        SettingDef {
            key: "metadata.tvdbApiKey",
            label: "TVDB API Key",
            description: "TVDB API key for anime/series metadata lookups.",
            env: "TVDB_API_KEY",
            value_type: "string",
            ui_kind: "string",
            secret: true,
            requires_restart: true,
            default_val: json!(""),
            current_val: json!(c.tvdb_api_key.clone().unwrap_or_default()),
        },
    ]
}

async fn get_settings(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let db_map = state.db.load_runtime_settings_map().await?;
    let keys: Vec<Value> = runtime_setting_defs()
        .into_iter()
        .map(|d| {
            let env_set = std::env::var(d.env)
                .map(|v| !v.trim().is_empty())
                .unwrap_or(false);
            let db_val = db_map.get(d.key).cloned();
            let source = if env_set {
                "environment"
            } else if db_val.is_some() {
                "database"
            } else {
                "default"
            };
            let effective = if env_set {
                d.current_val
            } else {
                db_val.unwrap_or(d.current_val)
            };
            let secret_set = d.secret && source != "default" && effective != json!("");
            json!({
                "key": d.key,
                "label": d.label,
                "description": d.description,
                "env": d.env,
                "requiresRestart": d.requires_restart,
                "secret": d.secret,
                "valueType": d.value_type,
                "default": d.default_val,
                "source": source,
                "value": if d.secret { json!("") } else { effective },
                "secretSet": secret_set,
                "ui": { "kind": d.ui_kind },
            })
        })
        .collect();
    Ok(ApiResponse::ok(json!({ "keys": keys, "managed": [] })))
}

async fn patch_settings(
    State(state): State<AppState>,
    Json(body): Json<serde_json::Map<String, Value>>,
) -> Result<impl IntoResponse, ServerError> {
    let defs: HashMap<&str, SettingDef> = runtime_setting_defs()
        .into_iter()
        .map(|d| (d.key, d))
        .collect();
    let mut updated = Vec::new();
    let mut requires_restart = false;

    for (k, v) in body {
        let Some(def) = defs.get(k.as_str()) else {
            continue;
        };
        if std::env::var(def.env).map(|s| !s.trim().is_empty()).unwrap_or(false) {
            continue;
        }
        if def.secret && v == json!("") {
            continue;
        }
        if def.secret && v.is_null() {
            state.db.delete_runtime_setting(&k).await?;
        } else {
            state.db.set_runtime_setting(&k, v, "admin").await?;
        }
        updated.push(k);
        if def.requires_restart {
            requires_restart = true;
        }
    }
    Ok(ApiResponse::ok(
        json!({ "updated": updated, "requiresRestart": requires_restart }),
    ))
}

#[derive(Debug, Deserialize)]
struct ResetSettingsBody {
    keys: Option<Vec<String>>,
}

async fn reset_settings(
    State(state): State<AppState>,
    Json(body): Json<ResetSettingsBody>,
) -> Result<impl IntoResponse, ServerError> {
    let mut reset = Vec::new();
    let mut skipped = Vec::new();
    let defs: HashMap<&str, SettingDef> = runtime_setting_defs()
        .into_iter()
        .map(|d| (d.key, d))
        .collect();

    for key in body.keys.unwrap_or_default() {
        if let Some(def) = defs.get(key.as_str()) {
            if std::env::var(def.env).map(|s| !s.trim().is_empty()).unwrap_or(false) {
                skipped.push(json!({ "key": key, "reason": format!("Overridden by {}", def.env) }));
                continue;
            }
        }
        if state.db.delete_runtime_setting(&key).await? {
            reset.push(key);
        }
    }
    Ok(ApiResponse::ok(json!({
        "reset": reset,
        "skipped": skipped,
        "requiresRestart": false,
    })))
}

async fn import_env_settings(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let mut imported = Vec::new();
    let mut skipped_default = Vec::new();
    let defs = runtime_setting_defs();
    let total = defs.len();

    for d in defs {
        if std::env::var(d.env).map(|s| !s.trim().is_empty()).unwrap_or(false) {
            if d.current_val == d.default_val {
                skipped_default.push(d.key);
            } else {
                state.db.set_runtime_setting(d.key, d.current_val, "admin").await?;
                imported.push(d.key);
            }
        }
    }
    Ok(ApiResponse::ok(json!({
        "imported": imported,
        "skippedAsDefault": skipped_default,
        "failed": [],
        "totalEnvKeys": total,
    })))
}

#[derive(Debug, Deserialize)]
struct ImportJsonBody {
    settings: Option<serde_json::Map<String, Value>>,
}

async fn import_json_settings(
    State(state): State<AppState>,
    Json(body): Json<ImportJsonBody>,
) -> Result<impl IntoResponse, ServerError> {
    let Some(map) = body.settings else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "Expected a settings object",
        )));
    };
    let mut imported = Vec::new();
    let skipped: Vec<Value> = Vec::new();
    for (k, v) in map {
        state.db.set_runtime_setting(&k, v, "admin").await?;
        imported.push(k);
    }
    Ok(ApiResponse::ok(json!({
        "imported": imported,
        "skipped": skipped,
        "failed": [],
        "requiresRestart": true,
    })))
}

#[derive(Debug, Deserialize)]
struct ExportQuery {
    download: Option<String>,
}

async fn export_settings(
    State(state): State<AppState>,
    Query(q): Query<ExportQuery>,
) -> Result<Response, ServerError> {
    let db_map = state.db.load_runtime_settings_map().await?;
    let mut settings = serde_json::Map::new();
    let mut masked = Vec::new();
    let secret_keys: Vec<&str> = runtime_setting_defs()
        .into_iter()
        .filter(|d| d.secret)
        .map(|d| d.key)
        .collect();

    for (k, v) in db_map {
        if secret_keys.contains(&k.as_str()) {
            settings.insert(k.clone(), Value::Null);
            masked.push(k);
        } else {
            settings.insert(k, v);
        }
    }
    let payload = json!({
        "exportedAt": Utc::now().to_rfc3339(),
        "version": state.db.settings_version(),
        "settings": settings,
        "maskedSecretKeys": masked,
    });
    if q.download.as_deref() == Some("1") {
        let stamp = Utc::now().format("%Y-%m-%dT%H-%M-%SZ");
        return Ok((
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/json; charset=utf-8".to_string()),
                (
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"aiostreams-settings-{stamp}.json\""),
                ),
            ],
            serde_json::to_string_pretty(&payload).unwrap_or_default(),
        )
            .into_response());
    }
    Ok(ApiResponse::ok(payload).into_response())
}

// ============================================================================
// Streams (Live, History, Bandwidth, Bans)
// ============================================================================

async fn streams_live() -> impl IntoResponse {
    ApiResponse::ok(STREAM_TRACKER.snapshot())
}

async fn streams_live_sse() -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let interval = tokio::time::interval(Duration::from_millis(1500));
    let ticks = stream::unfold(interval, |mut iv| async move {
        iv.tick().await;
        let mut val = serde_json::to_value(STREAM_TRACKER.snapshot()).unwrap_or_else(|_| json!({}));
        if let Some(obj) = val.as_object_mut() {
            obj.insert("tickMs".to_string(), json!(1500));
        }
        Some((Ok(Event::default().data(val.to_string())), iv))
    });
    Sse::new(ticks).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("hb"),
    )
}

#[derive(Debug, Deserialize)]
struct StreamHistoryQuery {
    limit: Option<usize>,
    offset: Option<usize>,
    username: Option<String>,
    transport: Option<String>,
    q: Option<String>,
}

async fn streams_history(
    State(state): State<AppState>,
    Query(q): Query<StreamHistoryQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let data = state
        .db
        .list_stream_history(
            q.limit.unwrap_or(50),
            q.offset.unwrap_or(0),
            q.username.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()),
            q.transport.filter(|s| s == "usenet" || s == "proxy"),
            q.q.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()),
        )
        .await?;
    Ok(ApiResponse::ok(data))
}

#[derive(Debug, Deserialize)]
struct DeleteStreamHistoryBody {
    ids: Option<Vec<String>>,
}

async fn delete_streams_history(
    State(state): State<AppState>,
    body: Option<Json<DeleteStreamHistoryBody>>,
) -> Result<impl IntoResponse, ServerError> {
    let ids = body.and_then(|b| b.0.ids);
    let deleted = state.db.delete_stream_history(ids).await?;
    Ok(ApiResponse::ok(json!({ "deleted": deleted })))
}

#[derive(Debug, Deserialize)]
struct BandwidthQuery {
    window: Option<String>,
}

async fn streams_bandwidth(
    State(state): State<AppState>,
    Query(q): Query<BandwidthQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let w = match q.window.as_deref() {
        Some("24h" | "7d" | "30d") => q.window.as_deref().unwrap(),
        _ => "30d",
    };
    Ok(ApiResponse::ok(state.db.bandwidth_overview(w).await?))
}

async fn stop_stream_session(Path(id): Path<String>) -> Result<impl IntoResponse, ServerError> {
    if !STREAM_TRACKER.stop_session(&id) {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "stream not found",
        )));
    }
    Ok(ApiResponse::ok(json!({ "stopped": true })))
}

async fn kill_user_streams(Path(username): Path<String>) -> impl IntoResponse {
    let stopped = STREAM_TRACKER.stop_user_streams(&username, None);
    ApiResponse::ok(json!({ "stopped": stopped }))
}

async fn list_bans(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    state.db.sync_stream_bans().await?;
    Ok(ApiResponse::ok(json!({ "bans": STREAM_TRACKER.list_bans() })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CreateBanBody {
    scope: Option<String>,
    username: Option<String>,
    target_key: Option<String>,
    reason: Option<String>,
    duration_ms: Option<i64>,
}

async fn create_ban(
    State(state): State<AppState>,
    Json(body): Json<CreateBanBody>,
) -> Result<impl IntoResponse, ServerError> {
    let Some(username) = body.username.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "username is required",
        )));
    };
    let scope = if body.scope.as_deref() == Some("target") {
        "target"
    } else {
        "user"
    };
    if scope == "target" && body.target_key.is_none() {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "targetKey is required for a target ban",
        )));
    }
    let now = Utc::now().timestamp_millis();
    let ban = StreamBanRecord {
        id: generate_uuid(),
        scope: scope.to_string(),
        username: username.to_string(),
        target_key: if scope == "target" { body.target_key.clone() } else { None },
        reason: body.reason,
        created_at: now,
        created_by: Some("admin".to_string()),
        expires_at: body.duration_ms.filter(|d| *d > 0).map(|d| now + d),
    };
    let saved = state.db.create_stream_ban(ban.clone()).await?;
    let stopped = STREAM_TRACKER.stop_user_streams(&saved.username, saved.target_key.as_deref());
    Ok(ApiResponse::ok(json!({ "ban": saved, "stopped": stopped })))
}

async fn lift_ban(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    if !state.db.lift_stream_ban(&id).await? {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "ban not found",
        )));
    }
    Ok(ApiResponse::ok(json!({ "lifted": true })))
}

// ============================================================================
// Reports
// ============================================================================

#[derive(Debug, Deserialize)]
struct PageQuery {
    page: Option<usize>,
}

async fn list_reports(
    State(state): State<AppState>,
    Query(q): Query<PageQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let page_size = 25;
    let (items, total) = state
        .db
        .list_app_reports(q.page.unwrap_or(1), page_size)
        .await?;
    Ok(ApiResponse::ok(json!({
        "items": items,
        "total": total,
        "pageSize": page_size,
    })))
}

#[derive(Debug, Deserialize)]
struct DeleteReportsBody {
    codes: Option<Vec<String>>,
    all: Option<bool>,
}

async fn delete_reports(
    State(state): State<AppState>,
    Json(body): Json<DeleteReportsBody>,
) -> Result<impl IntoResponse, ServerError> {
    let removed = state
        .db
        .delete_app_reports(body.all == Some(true), body.codes.unwrap_or_default())
        .await?;
    Ok(ApiResponse::ok(json!({ "removed": removed })))
}

async fn get_report(
    State(state): State<AppState>,
    Path(code): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let Some(report) = state.db.get_app_report(&code).await? else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "No report has that code",
        )));
    };
    Ok(ApiResponse::ok(report))
}

async fn delete_single_report(
    State(state): State<AppState>,
    Path(code): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let removed = state.db.delete_app_reports(false, vec![code]).await?;
    Ok(ApiResponse::ok(json!({ "removed": removed })))
}

// ============================================================================
// Blocklist
// ============================================================================

async fn build_blocklist_snapshot(state: &AppState) -> Result<Value, ApiError> {
    let (sources, targets, total, overrides) = state.db.blocklist_snapshot_raw().await?;
    let settings = state
        .db
        .get_kv_json("blocklist", "settings")
        .await?
        .unwrap_or_else(|| {
            json!({
                "quorum": 1,
                "backboneScope": "all",
                "backboneGrouping": "exact",
                "trustedBackbones": [],
                "publicExport": false,
                "publicExportScope": "local",
                "publicExportPassword": "",
            })
        });
    Ok(json!({
        "counts": { "total": total, "overrides": overrides },
        "sources": sources,
        "targets": targets,
        "providers": [
            {
                "id": "github-gist",
                "label": "GitHub Gist",
                "capabilities": {
                    "multiFile": true,
                    "binary": false,
                    "maxBytesPerFile": 39845888
                },
                "fields": [
                    {
                        "key": "token",
                        "label": "GitHub token",
                        "type": "password",
                        "required": true,
                        "secret": true,
                        "editPlaceholder": "(unchanged)",
                        "help": "Fine-grained tokens are recommended; the classic gist scope grants write access to all your gists."
                    },
                    {
                        "key": "gistId",
                        "label": "Gist ID",
                        "type": "text",
                        "help": "Leave blank to create a new gist on the first push.",
                        "editHelp": "Clear to create a fresh gist on the next push."
                    },
                    {
                        "key": "createPublic",
                        "label": "Create as public gist",
                        "type": "switch",
                        "default": false,
                        "help": "Secret gists are still readable by anyone with the URL, they just aren't listed."
                    }
                ]
            },
            {
                "id": "webhook",
                "label": "Webhook URL",
                "capabilities": {
                    "multiFile": false,
                    "binary": false
                },
                "fields": [
                    {
                        "key": "url",
                        "label": "Webhook URL",
                        "type": "text",
                        "required": true,
                        "placeholder": "https://example.com/blocklist"
                    }
                ]
            }
        ],
        "settings": settings,
        "publicExportEnv": {
            "publicExport": Value::Null,
            "publicExportScope": Value::Null,
            "publicExportPassword": Value::Null,
        },
        "backbones": { "mine": ["local"], "observed": [] },
    }))
}

async fn blocklist_snapshot(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

async fn blocklist_patch_settings(
    State(state): State<AppState>,
    Json(patch): Json<serde_json::Map<String, Value>>,
) -> Result<impl IntoResponse, ServerError> {
    let mut cur = state
        .db
        .get_kv_json("blocklist", "settings")
        .await?
        .unwrap_or_else(|| json!({}));
    if let Some(obj) = cur.as_object_mut() {
        for (k, v) in patch {
            obj.insert(k, v);
        }
    }
    state.db.set_kv_json("blocklist", "settings", cur).await?;
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BlocklistEntriesQuery {
    search: Option<String>,
    q: Option<String>,
    source: Option<String>,
    source_id: Option<String>,
    verdict: Option<String>,
    kind: Option<String>,
    page: Option<usize>,
    page_size: Option<usize>,
    limit: Option<usize>,
}

async fn blocklist_entries(
    State(state): State<AppState>,
    Query(q): Query<BlocklistEntriesQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let data = state
        .db
        .blocklist_list_entries(
            q.search.or(q.q),
            q.source.or(q.source_id),
            q.verdict,
            q.kind,
            q.page.unwrap_or(1),
            q.page_size.or(q.limit).unwrap_or(25),
        )
        .await?;
    Ok(ApiResponse::ok(data))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AddRemoteSourceBody {
    name: Option<String>,
    url: Option<String>,
    trust: Option<String>,
    refresh_seconds: Option<i64>,
}

pub(crate) async fn refresh_all_blocklist_sources(state: &AppState) -> Result<(usize, usize), ApiError> {
    let sources = state.db.blocklist_list_sources_urls().await?;
    let mut ok_cnt = 0;
    let mut err_cnt = 0;
    for (id, url) in sources {
        match state.http.get(&url).timeout(Duration::from_secs(15)).send().await {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(text) = resp.text().await {
                    let parsed_entries = parse_blocklist_payload(&text);
                    let _ = state.db.blocklist_replace_source_entries(&id, parsed_entries, "ok").await;
                    ok_cnt += 1;
                } else {
                    err_cnt += 1;
                }
            }
            _ => err_cnt += 1,
        }
    }
    Ok((ok_cnt, err_cnt))
}

async fn blocklist_add_remote(
    State(state): State<AppState>,
    Json(body): Json<AddRemoteSourceBody>,
) -> Result<impl IntoResponse, ServerError> {
    let Some(url) = body.url.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "url is required",
        )));
    };
    let name = body.name.unwrap_or_else(|| url.to_string());
    state
        .db
        .blocklist_add_remote_source(
            &name,
            url,
            body.trust.as_deref().unwrap_or("corroborate"),
            body.refresh_seconds.unwrap_or(21_600),
        )
        .await?;
    let (ok, fail) = refresh_all_blocklist_sources(&state).await?;
    let mut snap = build_blocklist_snapshot(&state).await?;
    if let Some(obj) = snap.as_object_mut() {
        obj.insert("affected".to_string(), json!(ok));
        obj.insert("failed".to_string(), json!(fail));
    }
    Ok(ApiResponse::ok(snap))
}

#[derive(Debug, Deserialize)]
struct SourcePatchBody {
    id: String,
    enabled: Option<bool>,
    trust: Option<String>,
    name: Option<String>,
}

async fn blocklist_patch_source(
    State(state): State<AppState>,
    Json(body): Json<SourcePatchBody>,
) -> Result<impl IntoResponse, ServerError> {
    state
        .db
        .blocklist_update_source(&body.id, body.enabled, body.trust, body.name)
        .await?;
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

#[derive(Debug, Deserialize)]
struct IdBody {
    id: String,
}

async fn blocklist_remove_source(
    State(state): State<AppState>,
    Json(body): Json<IdBody>,
) -> Result<impl IntoResponse, ServerError> {
    let affected = state.db.blocklist_remove_source(&body.id).await?;
    let mut snap = build_blocklist_snapshot(&state).await?;
    if let Some(obj) = snap.as_object_mut() {
        obj.insert("affected".to_string(), json!(affected));
        obj.insert("failed".to_string(), json!(0));
    }
    Ok(ApiResponse::ok(snap))
}

async fn blocklist_clear_source(
    State(state): State<AppState>,
    Json(body): Json<IdBody>,
) -> Result<impl IntoResponse, ServerError> {
    state
        .db
        .blocklist_replace_source_entries(&body.id, Vec::new(), "cleared")
        .await?;
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

async fn blocklist_refresh_sources(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, ServerError> {
    let (ok, fail) = refresh_all_blocklist_sources(&state).await?;
    let mut snap = build_blocklist_snapshot(&state).await?;
    if let Some(obj) = snap.as_object_mut() {
        obj.insert("affected".to_string(), json!(ok));
        obj.insert("failed".to_string(), json!(fail));
    }
    Ok(ApiResponse::ok(snap))
}

type BlocklistTuple = (String, String, String, Option<String>);

fn parse_blocklist_payload(text: &str) -> Vec<BlocklistTuple> {
    let mut parsed_entries = Vec::new();
    let infer_kind = |k: &str| -> &'static str {
        if k.starts_with("wd1:") || k.starts_with("nh1:") {
            "usenet"
        } else {
            "torrent"
        }
    };
    let push_obj = |item: &Value, out: &mut Vec<BlocklistTuple>| {
        if let Some(key) = item
            .get("key")
            .or_else(|| item.get("fingerprint"))
            .or_else(|| item.get("hash"))
            .and_then(|s| s.as_str())
        {
            let kind = item
                .get("kind")
                .and_then(|s| s.as_str())
                .unwrap_or_else(|| infer_kind(key));
            let verdict = item
                .get("verdict")
                .and_then(|s| s.as_str())
                .unwrap_or("dead");
            let reason = item
                .get("reason")
                .and_then(|s| s.as_str())
                .map(|s| s.to_string());
            out.push((
                key.to_string(),
                kind.to_string(),
                verdict.to_string(),
                reason,
            ));
        }
    };
    if let Ok(v) = serde_json::from_str::<Value>(text) {
        if let Some(arr) = v
            .get("entries")
            .and_then(|x| x.as_array())
            .or_else(|| v.as_array())
        {
            for item in arr {
                push_obj(item, &mut parsed_entries);
            }
            return parsed_entries;
        }
    }
    for line in text.lines().map(str::trim) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('{') {
            if let Ok(item) = serde_json::from_str::<Value>(line) {
                push_obj(&item, &mut parsed_entries);
            }
        } else {
            parsed_entries.push((
                line.to_string(),
                infer_kind(line).to_string(),
                "dead".to_string(),
                None,
            ));
        }
    }
    parsed_entries
}

async fn blocklist_create_target(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    let provider = body
        .get("provider")
        .and_then(|v| v.as_str())
        .unwrap_or("github-gist")
        .to_string();
    let name = body
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or("Publish Target")
        .to_string();
    let enabled = body.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
    let interval = body
        .get("intervalSeconds")
        .and_then(|v| v.as_i64())
        .unwrap_or(21_600);
    state
        .db
        .blocklist_upsert_target(None, &provider, &name, enabled, interval, body)
        .await?;
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

async fn blocklist_patch_target(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    let provider = body
        .get("provider")
        .and_then(|v| v.as_str())
        .unwrap_or("github-gist")
        .to_string();
    let name = body
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or("Target")
        .to_string();
    let enabled = body.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
    let interval = body
        .get("intervalSeconds")
        .and_then(|v| v.as_i64())
        .unwrap_or(21_600);
    state
        .db
        .blocklist_upsert_target(Some(id), &provider, &name, enabled, interval, body)
        .await?;
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

async fn blocklist_delete_target(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    state.db.blocklist_delete_target(&id).await?;
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

async fn blocklist_publish_target(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let Some((provider, mut cfg)) = state.db.blocklist_get_target_config(&id).await? else {
        return Err(ServerError(ApiError::new(ErrorCode::NotFound)));
    };
    let payload = state.db.blocklist_export_ndjson("local", "native").await?;
    let mut artifact_url: Option<String> = None;
    let filename = if provider == "github-gist" {
        "blocklist-local.ndjson".to_string()
    } else {
        format!("{provider}.ndjson")
    };
    let (ok, err) = if provider == "github-gist" {
        let token = cfg
            .get("token")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if token.is_empty() {
            (false, Some("GitHub token is required".to_string()))
        } else {
            let gist_id = cfg
                .get("gistId")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let create_public = cfg
                .get("createPublic")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let (req, is_create) = match &gist_id {
                Some(gid) => (
                    state.http.patch(format!("https://api.github.com/gists/{gid}")).json(&json!({
                        "files": { filename.clone(): { "content": payload } }
                    })),
                    false,
                ),
                None => (
                    state.http.post("https://api.github.com/gists").json(&json!({
                        "description": "AIOStreams release blocklist",
                        "public": create_public,
                        "files": { filename.clone(): { "content": payload } }
                    })),
                    true,
                ),
            };
            match req
                .bearer_auth(&token)
                .header(header::USER_AGENT, "AIOStreams-RS")
                .header(header::ACCEPT, "application/vnd.github+json")
                .timeout(Duration::from_secs(30))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    let body: Value = resp.json().await.unwrap_or_else(|_| json!({}));
                    let new_gid = body
                        .get("id")
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                        .or(gist_id);
                    let owner = body
                        .get("owner")
                        .and_then(|o| o.get("login"))
                        .and_then(|v| v.as_str());
                    if let (Some(login), Some(gid)) = (owner, new_gid.as_deref()) {
                        artifact_url = Some(format!(
                            "https://gist.githubusercontent.com/{login}/{gid}/raw/{filename}"
                        ));
                    }
                    if is_create {
                        if let Some(gid) = new_gid {
                            if let Some(obj) = cfg.as_object_mut() {
                                obj.insert("gistId".to_string(), json!(gid));
                            }
                            let name = cfg
                                .get("name")
                                .and_then(|v| v.as_str())
                                .unwrap_or("GitHub Gist")
                                .to_string();
                            let enabled = cfg
                                .get("enabled")
                                .and_then(|v| v.as_bool())
                                .unwrap_or(true);
                            let interval = cfg
                                .get("intervalSeconds")
                                .and_then(|v| v.as_i64())
                                .unwrap_or(21_600);
                            let _ = state
                                .db
                                .blocklist_upsert_target(
                                    Some(id.clone()),
                                    &provider,
                                    &name,
                                    enabled,
                                    interval,
                                    cfg,
                                )
                                .await;
                        }
                    }
                    (true, None)
                }
                Ok(resp) => (false, Some(format!("GitHub HTTP {}", resp.status()))),
                Err(e) => (false, Some(e.to_string())),
            }
        }
    } else {
        let target_url = cfg.get("url").and_then(|v| v.as_str()).unwrap_or("");
        if target_url.is_empty() {
            (false, Some("No target URL configured".to_string()))
        } else {
            artifact_url = Some(target_url.to_string());
            match state
                .http
                .post(target_url)
                .header(header::CONTENT_TYPE, "application/x-ndjson")
                .body(payload)
                .timeout(Duration::from_secs(15))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => (true, None),
                Ok(resp) => (false, Some(format!("HTTP {}", resp.status()))),
                Err(e) => (false, Some(e.to_string())),
            }
        }
    };
    let art = json!([{
        "format": "native",
        "scope": "local",
        "gzip": false,
        "filename": filename,
        "url": artifact_url,
        "pushedAt": Utc::now().timestamp_millis(),
    }]);
    state.db.blocklist_mark_target_pushed(&id, ok, err, art).await;
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

#[derive(Debug, Deserialize)]
struct MarkBody {
    key: Option<String>,
    releases: Option<Vec<Vec<String>>>,
    kind: Option<String>,
    verdict: Option<String>,
    reason: Option<String>,
}

fn infer_release_kind(key: &str, explicit: Option<&str>) -> String {
    if let Some(k) = explicit {
        return k.to_string();
    }
    if key.starts_with("wd1:") || key.starts_with("nh1:") {
        "usenet".to_string()
    } else {
        "torrent".to_string()
    }
}

fn collect_mark_keys(body: &MarkBody) -> Vec<String> {
    let mut keys = Vec::new();
    if let Some(ref rels) = body.releases {
        for group in rels {
            for k in group {
                if !k.trim().is_empty() && !keys.contains(k) {
                    keys.push(k.clone());
                }
            }
        }
    }
    if let Some(ref k) = body.key {
        if !k.trim().is_empty() && !keys.contains(k) {
            keys.push(k.clone());
        }
    }
    keys
}

async fn blocklist_mark(
    State(state): State<AppState>,
    Json(body): Json<MarkBody>,
) -> Result<impl IntoResponse, ServerError> {
    let keys = collect_mark_keys(&body);
    if keys.is_empty() {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "release key is required",
        )));
    }
    let verdict = body.verdict.as_deref().unwrap_or("dead");
    for k in keys {
        let kd = infer_release_kind(&k, body.kind.as_deref());
        state
            .db
            .blocklist_mark(&k, &kd, verdict, body.reason.clone())
            .await?;
    }
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

async fn blocklist_unmark(
    State(state): State<AppState>,
    Json(body): Json<MarkBody>,
) -> Result<impl IntoResponse, ServerError> {
    let keys = collect_mark_keys(&body);
    if keys.is_empty() {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::BadRequest,
            "release key is required",
        )));
    }
    for k in keys {
        state.db.blocklist_unmark(&k, body.reason.clone()).await?;
    }
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

#[derive(Debug, Deserialize)]
struct BlocklistKeyQuery {
    key: Option<String>,
}

async fn blocklist_delete_entries(
    State(state): State<AppState>,
    Query(q): Query<BlocklistKeyQuery>,
) -> Result<impl IntoResponse, ServerError> {
    if let Some(k) = q.key.filter(|s| !s.trim().is_empty()) {
        state.db.blocklist_delete_entries(vec![k]).await?;
    }
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

async fn blocklist_overrides(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    Ok(ApiResponse::ok(
        json!({ "overrides": state.db.blocklist_list_overrides().await? }),
    ))
}

async fn blocklist_delete_override(
    State(state): State<AppState>,
    Query(q): Query<BlocklistKeyQuery>,
) -> Result<impl IntoResponse, ServerError> {
    if let Some(k) = q.key.filter(|s| !s.trim().is_empty()) {
        state.db.blocklist_delete_override(&k).await?;
    } else {
        state.db.blocklist_clear_all_overrides().await?;
    }
    Ok(ApiResponse::ok(build_blocklist_snapshot(&state).await?))
}

#[derive(Debug, Deserialize)]
struct BlocklistExportQuery {
    format: Option<String>,
    scope: Option<String>,
}

async fn blocklist_export(
    State(state): State<AppState>,
    Query(q): Query<BlocklistExportQuery>,
) -> Result<Response, ServerError> {
    let format = q.format.as_deref().unwrap_or("native");
    let scope = q.scope.as_deref().unwrap_or("local");
    let ndjson = state.db.blocklist_export_ndjson(scope, format).await?;
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
        ndjson,
    )
        .into_response())
}

// ============================================================================
// Arr (Sonarr / Radarr)
// ============================================================================

async fn arr_get_instances(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let raw = state
        .db
        .get_kv_json("arr", "instances")
        .await?
        .unwrap_or_else(|| json!([]));
    let masked: Vec<Value> = raw
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|mut item| {
            let has_key = item
                .get("apiKey")
                .and_then(|v| v.as_str())
                .map(|s| !s.is_empty())
                .unwrap_or(false);
            if let Some(obj) = item.as_object_mut() {
                obj.remove("apiKey");
                obj.insert("hasApiKey".to_string(), json!(has_key));
            }
            item
        })
        .collect();
    Ok(ApiResponse::ok(json!({ "instances": masked })))
}

#[derive(Debug, Deserialize)]
struct ArrInstancesBody {
    instances: Vec<Value>,
}

async fn arr_put_instances(
    State(state): State<AppState>,
    Json(body): Json<ArrInstancesBody>,
) -> Result<impl IntoResponse, ServerError> {
    let existing = state
        .db
        .get_kv_json("arr", "instances")
        .await?
        .unwrap_or_else(|| json!([]));
    let prev_keys: HashMap<String, String> = existing
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|v| {
            let id = v.get("id")?.as_str()?.to_string();
            let key = v.get("apiKey")?.as_str()?.to_string();
            Some((id, key))
        })
        .collect();

    let mut saved = Vec::new();
    for mut inst in body.instances {
        let id = inst
            .get("id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(generate_uuid);
        if let Some(obj) = inst.as_object_mut() {
            obj.insert("id".to_string(), json!(id));
            if obj.get("apiKey").and_then(|v| v.as_str()) == Some("__stored__") {
                if let Some(prev) = prev_keys.get(&id) {
                    obj.insert("apiKey".to_string(), json!(prev));
                }
            }
        }
        saved.push(inst);
    }
    state.db.set_kv_json("arr", "instances", Value::Array(saved)).await?;
    arr_get_instances(State(state)).await
}

async fn arr_test_instance(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    let url = body.get("url").and_then(|v| v.as_str()).unwrap_or("").trim_end_matches('/');
    let mut api_key = body.get("apiKey").and_then(|v| v.as_str()).unwrap_or("").to_string();
    if api_key == "__stored__" {
        if let Some(id) = body.get("id").and_then(|v| v.as_str()) {
            if let Ok(Some(existing)) = state.db.get_kv_json("arr", "instances").await {
                if let Some(found) = existing
                    .as_array()
                    .and_then(|a| a.iter().find(|x| x.get("id").and_then(|v| v.as_str()) == Some(id)))
                {
                    api_key = found.get("apiKey").and_then(|v| v.as_str()).unwrap_or("").to_string();
                }
            }
        }
    }
    if url.is_empty() {
        return Ok(ApiResponse::ok(json!({ "ok": false, "error": "URL is required" })));
    }
    let test_url = format!("{url}/api/v3/system/status");
    match state
        .http
        .get(&test_url)
        .header("X-Api-Key", api_key)
        .timeout(Duration::from_secs(8))
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let info = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
            Ok(ApiResponse::ok(json!({
                "ok": true,
                "version": info.get("version"),
                "appName": info.get("appName"),
            })))
        }
        Ok(resp) => Ok(ApiResponse::ok(
            json!({ "ok": false, "error": format!("HTTP {}", resp.status()) }),
        )),
        Err(e) => Ok(ApiResponse::ok(json!({ "ok": false, "error": e.to_string() }))),
    }
}

async fn arr_get_queue_rules(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let rules = state
        .db
        .get_kv_json("arr", "queue_rules")
        .await?
        .unwrap_or_else(|| json!([]));
    Ok(ApiResponse::ok(json!({ "rules": rules })))
}

async fn arr_put_queue_rules(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    let rules = body.get("rules").cloned().unwrap_or_else(|| json!([]));
    state.db.set_kv_json("arr", "queue_rules", rules.clone()).await?;
    Ok(ApiResponse::ok(json!({ "rules": rules })))
}

async fn arr_run_repairs(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    Ok(ApiResponse::ok(run_arr_repairs_once(&state).await?))
}

pub(crate) async fn run_arr_repairs_once(state: &AppState) -> Result<Value, ApiError> {
    let instances = state
        .db
        .get_kv_json("arr", "instances")
        .await?
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let rules = state
        .db
        .get_kv_json("arr", "queue_rules")
        .await?
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();

    let active_rules: Vec<(String, String)> = rules
        .into_iter()
        .filter(|r| r.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false))
        .filter_map(|r| {
            let phrase = r.get("phrase")?.as_str()?.trim().to_ascii_lowercase();
            let action = r.get("action").and_then(|v| v.as_str()).unwrap_or("remove").to_string();
            if phrase.is_empty() { None } else { Some((phrase, action)) }
        })
        .collect();

    let mut checked = 0usize;
    let mut repaired = 0usize;
    for inst in instances {
        if !inst.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true) {
            continue;
        }
        let Some(base) = inst.get("url").and_then(|v| v.as_str()).map(|s| s.trim_end_matches('/')) else {
            continue;
        };
        let api_key = inst.get("apiKey").and_then(|v| v.as_str()).unwrap_or("");
        let Ok(resp) = state
            .http
            .get(format!("{base}/api/v3/queue?pageSize=200"))
            .header("X-Api-Key", api_key)
            .timeout(Duration::from_secs(10))
            .send()
            .await
        else {
            continue;
        };
        let Ok(qjson) = resp.json::<Value>().await else {
            continue;
        };
        let Some(records) = qjson.get("records").and_then(|v| v.as_array()) else {
            continue;
        };
        for item in records {
            checked += 1;
            let hay = format!(
                "{} {}",
                item.get("title").and_then(|v| v.as_str()).unwrap_or(""),
                item.get("errorMessage").and_then(|v| v.as_str()).unwrap_or("")
            )
            .to_ascii_lowercase();
            if let Some((_, action)) = active_rules.iter().find(|(p, _)| hay.contains(p.as_str())) {
                if let Some(qid) = item.get("id").and_then(|v| v.as_u64()) {
                    let blocklist = action == "blocklist" || action == "blocklist_search";
                    let del_url = format!("{base}/api/v3/queue/{qid}?removeFromClient=true&blocklist={blocklist}");
                    if let Ok(r) = state
                        .http
                        .delete(del_url)
                        .header("X-Api-Key", api_key)
                        .timeout(Duration::from_secs(8))
                        .send()
                        .await
                    {
                        if r.status().is_success() {
                            repaired += 1;
                        }
                    }
                }
            }
        }
    }
    Ok(json!({ "checked": checked, "repaired": repaired }))
}

// ============================================================================
// Engine, Usenet, Torrents, Media Info, FUSE Shares
// ============================================================================

async fn engine_status(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let (usenet_cnt, torrent_cnt, _kept, disk_bytes) = state.db.engine_library_counts().await?;
    let uptime_ms = (Utc::now() - state.started_at).num_milliseconds().max(0) as u64;
    let route = json!({ "via": "direct" });
    Ok(ApiResponse::ok(json!({
        "program": {
            "running": true,
            "pid": std::process::id(),
            "info": {
                "version": aiostreams_core::constants::AIOSTREAMS_VERSION,
                "uptimeMs": uptime_ms,
            }
        },
        "engines": {
            "usenet": { "state": "running", "route": route.clone() },
            "torrent": { "state": "running", "route": route },
        },
        "library": { "usenet": usenet_cnt, "torrent": torrent_cnt },
        "disk": { "usenetBytes": disk_bytes, "torrentBytes": 0 },
    })))
}

#[derive(Debug, Deserialize)]
struct EngineLibraryQuery {
    kind: Option<String>,
    states: Option<String>,
    q: Option<String>,
    sort: Option<String>,
    dir: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn engine_library(
    State(state): State<AppState>,
    Query(q): Query<EngineLibraryQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let states: Vec<String> = q
        .states
        .as_deref()
        .map(|s| {
            s.split(',')
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let res = state
        .db
        .engine_library_list(
            q.kind,
            states,
            q.q,
            q.sort,
            q.dir,
            q.limit.unwrap_or(50),
            q.offset.unwrap_or(0),
        )
        .await?;
    Ok(ApiResponse::ok(res))
}

async fn engine_library_stream(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let ticks = stream::unfold((state, true), |(st, first)| async move {
        if !first {
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
        let payload = st
            .db
            .engine_library_list(None, Vec::new(), None, None, None, 50, 0)
            .await
            .unwrap_or_else(|_| json!({ "items": [], "total": 0 }));
        let ev = Event::default().data(payload.to_string());
        Some((Ok(ev), (st, false)))
    });
    Sse::new(ticks).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("hb"),
    )
}

#[derive(Debug, Deserialize)]
struct ProtectBody {
    #[serde(rename = "protected")]
    is_protected: Option<bool>,
}

async fn engine_protect(
    State(state): State<AppState>,
    Path((kind, id)): Path<(String, String)>,
    Json(body): Json<ProtectBody>,
) -> Result<impl IntoResponse, ServerError> {
    let val = body.is_protected.unwrap_or(true);
    let ok = state.db.engine_library_set_protected(&kind, &id, val).await?;
    if !ok {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "No such item in the library",
        )));
    }
    Ok(ApiResponse::ok(json!({ "protected": val })))
}

async fn engine_archive(
    State(state): State<AppState>,
    Path((kind, id)): Path<(String, String)>,
) -> Result<impl IntoResponse, ServerError> {
    let Some((name, _, _, _, _, _, _)) = state.db.engine_library_get_item(&kind, &id).await? else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "No such item in the library",
        )));
    };
    let encoded_name = urlencoding::encode(&name);
    let url = format!("/api/v1/engine/archive/{kind}:{id}/{encoded_name}.tar");
    Ok(ApiResponse::ok(json!({ "url": url, "filename": format!("{name}.tar") })))
}

async fn build_usenet_live(state: &AppState) -> Value {
    use aiostreams_core::nntp::USENET_METRICS;
    let (bps, peak_bps, articles_1m, errors_1m, bytes_1m) = USENET_METRICS.live_rates();
    let raw_providers = state
        .db
        .get_kv_json("usenet", "providers")
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| json!([]));
    let providers: Vec<Value> = raw_providers
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|p| {
            let pid = p.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let host = p.get("host").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let name = p.get("name").and_then(|v| v.as_str()).map(str::to_string);
            let enabled = p.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
            let max_conn = p.get("connections").and_then(|v| v.as_u64()).unwrap_or(10);
            let key = if pid.is_empty() { host } else { pid.clone() };
            let last_ok = USENET_METRICS.provider_last_ok_ms.get(&key).map(|v| *v.value());
            let last_err = USENET_METRICS.provider_errors.get(&key).map(|v| v.value().clone());
            let st = if !enabled {
                "disabled"
            } else if last_err.is_some() {
                "offline"
            } else {
                "online"
            };
            json!({
                "id": key,
                "name": name,
                "state": st,
                "total": 0,
                "idle": 0,
                "acquired": 0,
                "available": max_conn,
                "max": max_conn,
                "tripped": false,
                "throttled": false,
                "isBackup": p.get("isBackup").and_then(|v| v.as_bool()).unwrap_or(false),
                "freeSlots": max_conn,
                "throughput": 0,
                "queued": 0,
                "lastDialOkAt": last_ok,
                "lastDialError": last_err.map(|msg| json!({ "at": Utc::now().timestamp_millis(), "kind": "connect", "message": msg })),
            })
        })
        .collect();
    let global_max: u64 = providers
        .iter()
        .filter_map(|p| p.get("max").and_then(|v| v.as_u64()))
        .sum();
    json!({
        "live": {
            "activeStreams": 0,
            "currentBytesPerSec": bps,
            "peakBytesPerSec": peak_bps,
            "articlesLastMinute": articles_1m,
            "errorsLastMinute": errors_1m,
            "memoryHeld": 0,
            "memoryBudget": 64 * 1024 * 1024,
            "bytesLastMinute": bytes_1m,
        },
        "pool": {
            "providers": providers,
            "globalDownloadsInUse": 0,
            "globalDownloadMax": global_max,
            "globalDownloadsOnWire": 0,
            "globalDownloadsWaiting": 0,
        },
        "cache": { "hits": 0, "misses": 0, "hitRate": 0, "diskBytes": 0, "diskCount": 0, "diskHits": 0 },
        "streams": [],
    })
}

async fn usenet_stats(State(state): State<AppState>) -> impl IntoResponse {
    use aiostreams_core::nntp::USENET_METRICS;
    let mut base = build_usenet_live(&state).await;
    let articles = USENET_METRICS.total_articles.load(Ordering::Relaxed);
    let bytes = USENET_METRICS.total_bytes.load(Ordering::Relaxed);
    let errors = USENET_METRICS.total_errors.load(Ordering::Relaxed);
    let missing = USENET_METRICS.total_missing.load(Ordering::Relaxed);
    let lat_sum = USENET_METRICS.provider_latency_sum_ms.load(Ordering::Relaxed);
    let lat_cnt = USENET_METRICS.provider_latency_count.load(Ordering::Relaxed);
    let avg_ms = (lat_cnt > 0).then_some(lat_sum / lat_cnt.max(1));
    if let Some(obj) = base.as_object_mut() {
        obj.insert("window".to_string(), json!("24h"));
        obj.insert("generatedAt".to_string(), json!(Utc::now().timestamp_millis()));
        obj.insert("bucketMs".to_string(), json!(3_600_000));
        obj.insert(
            "totals".to_string(),
            json!({
                "articles": articles,
                "bytes": bytes,
                "errors": errors,
                "missing": missing,
                "undecodable": 0,
                "avgLatencyMs": avg_ms,
                "avgArticleMs": avg_ms.unwrap_or(0),
                "avgBytesPerSec": 0
            }),
        );
        obj.insert("providers".to_string(), json!([]));
        obj.insert("indexers".to_string(), json!([]));
        obj.insert("throughput".to_string(), json!([]));
    }
    ApiResponse::ok(base)
}

async fn usenet_reset() -> impl IntoResponse {
    aiostreams_core::nntp::USENET_METRICS.reset();
    ApiResponse::ok(json!({ "reset": true }))
}

async fn usenet_live(State(state): State<AppState>) -> impl IntoResponse {
    ApiResponse::ok(build_usenet_live(&state).await)
}

async fn usenet_live_sse(State(state): State<AppState>) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let ticks = stream::unfold((state, true), |(st, first)| async move {
        if !first {
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
        let mut payload = build_usenet_live(&st).await;
        if let Some(obj) = payload.as_object_mut() {
            obj.insert("tickMs".to_string(), json!(1500));
        }
        let ev = Event::default().data(payload.to_string());
        Some((Ok(ev), (st, false)))
    });
    Sse::new(ticks).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("hb"),
    )
}

async fn usenet_get_providers(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let raw = state
        .db
        .get_kv_json("usenet", "providers")
        .await?
        .unwrap_or_else(|| json!([]));
    let masked: Vec<Value> = raw
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|mut item| {
            let has_pw = item
                .get("password")
                .and_then(|v| v.as_str())
                .map(|s| !s.is_empty())
                .unwrap_or(false);
            if let Some(obj) = item.as_object_mut() {
                if has_pw {
                    obj.insert("password".to_string(), json!("__stored__"));
                }
            }
            item
        })
        .collect();
    Ok(ApiResponse::ok(json!({ "providers": masked })))
}

async fn usenet_put_providers(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    let prev = state
        .db
        .get_kv_json("usenet", "providers")
        .await?
        .unwrap_or_else(|| json!([]));
    let prev_map: HashMap<String, String> = prev
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|p| {
            let id = p.get("id").and_then(|v| v.as_str())?.to_string();
            let pw = p.get("password").and_then(|v| v.as_str())?.to_string();
            Some((id, pw))
        })
        .collect();
    let incoming = body
        .get("providers")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let merged: Vec<Value> = incoming
        .into_iter()
        .map(|mut item| {
            let id = item
                .get("id")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if item.get("password").and_then(|v| v.as_str()) == Some("__stored__") {
                if let Some(old_pw) = prev_map.get(&id) {
                    if let Some(obj) = item.as_object_mut() {
                        obj.insert("password".to_string(), json!(old_pw));
                    }
                }
            }
            item
        })
        .collect();
    state
        .db
        .set_kv_json("usenet", "providers", Value::Array(merged))
        .await?;
    usenet_get_providers(State(state)).await
}

async fn usenet_test_provider(Json(body): Json<Value>) -> impl IntoResponse {
    ApiResponse::ok(aiostreams_core::nntp::test_nntp_provider(&body).await)
}

async fn usenet_speedtest_provider(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let raw = state
        .db
        .get_kv_json("usenet", "providers")
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| json!([]));
    if let Some(provider) = raw
        .as_array()
        .and_then(|arr| arr.iter().find(|p| p.get("id").and_then(|v| v.as_str()) == Some(id.as_str())))
    {
        return ApiResponse::ok(aiostreams_core::nntp::speedtest_nntp_provider(provider).await);
    }
    ApiResponse::ok(json!({ "ok": false, "error": "Provider not found" }))
}

async fn usenet_library_add(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    let urls = body
        .get("urls")
        .or_else(|| body.get("links"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let cat = body.get("category").and_then(|v| v.as_str());
    let mut added = 0usize;
    for line in urls.lines().map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(resp) = state
            .http
            .get(line)
            .timeout(Duration::from_secs(20))
            .send()
            .await
        {
            if resp.status().is_success() {
                if let Ok(xml) = resp.text().await {
                    if let Ok(parsed) = aiostreams_core::nntp::parse_nzb_xml(&xml) {
                        let files: Vec<_> = parsed
                            .files
                            .into_iter()
                            .map(|f| {
                                let seg_json = serde_json::to_string(&f.segments).ok();
                                (f.name.clone(), f.name, f.total_bytes, None, seg_json)
                            })
                            .collect();
                        let rk = format!("nh1:{}", parsed.nzb_hash);
                        state
                            .db
                            .engine_library_upsert(
                                "usenet",
                                &parsed.nzb_hash,
                                &parsed.name,
                                cat,
                                "dashboard",
                                "ready",
                                None,
                                Some(&rk),
                                Some(line),
                                None,
                                false,
                                false,
                                false,
                                parsed.total_bytes,
                                files,
                            )
                            .await?;
                        added += 1;
                    }
                }
            }
        }
    }
    if let Some(xml) = body.get("nzb").and_then(|v| v.as_str()) {
        if let Ok(parsed) = aiostreams_core::nntp::parse_nzb_xml(xml) {
            let files: Vec<_> = parsed
                .files
                .into_iter()
                .map(|f| {
                    let seg_json = serde_json::to_string(&f.segments).ok();
                    (f.name.clone(), f.name, f.total_bytes, None, seg_json)
                })
                .collect();
            let rk = format!("nh1:{}", parsed.nzb_hash);
            state
                .db
                .engine_library_upsert(
                    "usenet",
                    &parsed.nzb_hash,
                    &parsed.name,
                    cat,
                    "dashboard",
                    "ready",
                    None,
                    Some(&rk),
                    None,
                    None,
                    false,
                    false,
                    false,
                    parsed.total_bytes,
                    files,
                )
                .await?;
            added += 1;
        }
    }
    Ok(ApiResponse::ok(json!({ "added": added })))
}

async fn usenet_library_files(
    State(state): State<AppState>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    if state
        .db
        .engine_library_get_item("usenet", &hash)
        .await?
        .is_none()
    {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "Usenet release not found",
        )));
    }
    let files = state.db.engine_library_get_files("usenet", &hash).await?;
    let list: Vec<Value> = files
        .into_iter()
        .map(|(idx, path, name, size, _, _)| {
            json!({
                "index": idx,
                "path": path,
                "name": name,
                "size": size,
            })
        })
        .collect();
    Ok(ApiResponse::ok(json!({ "files": list })))
}

async fn usenet_library_delete(
    State(state): State<AppState>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let deleted = state.db.engine_library_delete("usenet", &hash).await?;
    Ok(ApiResponse::ok(json!({ "deleted": deleted })))
}

async fn usenet_library_clear(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let removed = state.db.engine_library_clear("usenet").await?;
    Ok(ApiResponse::ok(json!({ "removed": removed })))
}

async fn torrents_overview(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let (_, _, kept, _) = state.db.engine_library_counts().await?;
    Ok(ApiResponse::ok(json!({
        "enabled": true,
        "status": { "streams": 0, "downRate": 0, "upRate": 0 },
        "listenPort": 0,
        "kept": kept,
        "seeding": 0,
    })))
}

async fn torrents_add(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    let links = body
        .get("links")
        .or_else(|| body.get("urls"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let cat = body.get("category").and_then(|v| v.as_str());
    let mut added = 0usize;
    for line in links.lines().map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((hash, dn)) = aiostreams_core::nntp::parse_magnet_uri(line) {
            let name = dn.unwrap_or_else(|| hash.clone());
            let rk = format!("btih:{hash}");
            state
                .db
                .engine_library_upsert(
                    "torrent",
                    &hash,
                    &name,
                    cat,
                    "dashboard",
                    "ready",
                    None,
                    Some(&rk),
                    None,
                    Some(line),
                    false,
                    true,
                    false,
                    0,
                    Vec::new(),
                )
                .await?;
            added += 1;
        } else if line.starts_with("http://") || line.starts_with("https://") {
            if let Ok(resp) = state
                .http
                .get(line)
                .timeout(Duration::from_secs(15))
                .send()
                .await
            {
                if let Ok(bytes) = resp.bytes().await {
                    if let Ok(parsed) = aiostreams_core::nntp::parse_torrent_bytes(&bytes) {
                        let rk = format!("btih:{}", parsed.info_hash);
                        let mag = format!("magnet:?xt=urn:btih:{}", parsed.info_hash);
                        let files: Vec<_> = parsed
                            .files
                            .into_iter()
                            .map(|f| (f.path, f.name, f.size, None, None))
                            .collect();
                        state
                            .db
                            .engine_library_upsert(
                                "torrent",
                                &parsed.info_hash,
                                &parsed.name,
                                cat,
                                "dashboard",
                                "ready",
                                None,
                                Some(&rk),
                                Some(line),
                                Some(&mag),
                                parsed.is_private,
                                true,
                                false,
                                parsed.total_bytes,
                                files,
                            )
                            .await?;
                        added += 1;
                    }
                }
            }
        }
    }
    Ok(ApiResponse::ok(json!({ "added": added })))
}

async fn torrents_requeue(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    if let Some(hash) = body.get("hash").and_then(|v| v.as_str()) {
        let _ = state.db.engine_library_set_state("torrent", hash, "queued").await?;
    }
    Ok(ApiResponse::ok(json!({ "requeued": true })))
}

async fn torrents_item_get(
    State(state): State<AppState>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let Some((name, category, st, sz, kept, hidden, added_at)) =
        state.db.engine_library_get_item("torrent", &hash).await?
    else {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "No torrent in the library has that hash",
        )));
    };
    let files = state.db.engine_library_get_files("torrent", &hash).await?;
    let f_vals: Vec<Value> = files
        .into_iter()
        .map(|(idx, path, fname, fsz, _, _)| {
            json!({ "index": idx, "path": path, "name": fname, "size": fsz })
        })
        .collect();
    Ok(ApiResponse::ok(json!({
        "hash": hash,
        "name": name,
        "category": category,
        "status": st,
        "size": sz,
        "kept": kept,
        "hidden": hidden,
        "addedAt": added_at,
        "files": f_vals,
    })))
}

async fn torrents_item_keep(
    State(state): State<AppState>,
    Path(hash): Path<String>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ServerError> {
    let kept = body.get("kept").and_then(|v| v.as_bool()).unwrap_or(true);
    let ok = state.db.engine_library_set_kept(&hash, kept).await?;
    if !ok {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "No torrent in the library has that hash",
        )));
    }
    Ok(ApiResponse::ok(json!({ "kept": kept })))
}

async fn torrents_item_repair(
    State(state): State<AppState>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let ok = state.db.engine_library_set_state("torrent", &hash, "ready").await?;
    if !ok {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "No torrent in the library has that hash",
        )));
    }
    Ok(ApiResponse::ok(json!({ "repaired": true })))
}

async fn torrents_item_delete(
    State(state): State<AppState>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, ServerError> {
    let deleted = state.db.engine_library_delete("torrent", &hash).await?;
    Ok(ApiResponse::ok(json!({ "deleted": deleted })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MediaInfoProbesQuery {
    limit: Option<usize>,
    offset: Option<usize>,
    outcome: Option<String>,
    path: Option<String>,
    kind: Option<String>,
    q: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MediaInfoFilesQuery {
    limit: Option<usize>,
    offset: Option<usize>,
    kind: Option<String>,
    origin: Option<String>,
    nzb: Option<String>,
    hash: Option<String>,
    q: Option<String>,
}

async fn media_info_job_cancel(Path(id): Path<String>) -> Result<impl IntoResponse, ServerError> {
    if !MEDIA_INFO_PROBER.cancel(&id) {
        return Err(ServerError(ApiError::with_message(
            ErrorCode::NotFound,
            "probe not found",
        )));
    }
    Ok(ApiResponse::ok(json!({ "cancelled": true })))
}

#[derive(Debug, Deserialize)]
struct ActivityWindowQuery {
    window: Option<String>,
}

async fn torrents_live() -> impl IntoResponse {
    ApiResponse::ok(Value::Null)
}

async fn torrents_activity(Query(q): Query<ActivityWindowQuery>) -> impl IntoResponse {
    let window = match q.window.as_deref() {
        Some("7d") => "7d",
        Some("30d") => "30d",
        Some("all") => "all",
        _ => "24h",
    };
    let bucket_ms = match window {
        "24h" => 3_600_000_i64,
        "7d" => 6 * 3_600_000_i64,
        _ => 24 * 3_600_000_i64,
    };
    ApiResponse::ok(json!({
        "window": window,
        "generatedAt": Utc::now().timestamp_millis(),
        "bucketMs": bucket_ms,
        "totals": {
            "downloaded": 0,
            "uploaded": 0,
            "wasted": 0,
            "cacheReads": 0,
        },
        "throughput": [],
    }))
}

async fn torrents_clear() -> impl IntoResponse {
    ApiResponse::ok(json!({ "removed": 0 }))
}

async fn media_info_summary(State(state): State<AppState>) -> Result<impl IntoResponse, ServerError> {
    let ffprobe_path = configured_ffprobe_path();
    let version = ffprobe_version(&ffprobe_path).await;
    let missing = version.is_none();
    let probing = configured_probe_enabled();
    let summary = state
        .db
        .media_info_summary(
            &ffprobe_path,
            version,
            missing,
            probing,
            MEDIA_INFO_PROBER.lookup_activity(),
            configured_probe_on(),
            configured_store_probes(),
            configured_backfill_sources(),
        )
        .await?;
    Ok(ApiResponse::ok(summary))
}

async fn media_info_live() -> impl IntoResponse {
    let snap = MEDIA_INFO_PROBER.snapshot(&configured_ffprobe_path(), configured_probe_enabled());
    ApiResponse::ok(snap)
}

async fn media_info_live_sse() -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let init = json!(MEDIA_INFO_PROBER.snapshot(
        &configured_ffprobe_path(),
        configured_probe_enabled()
    ))
    .to_string();
    let init_stream = stream::once(async move { Ok(Event::default().data(init)) });
    let rx = MEDIA_INFO_PROBER.subscribe();
    let updates = stream::unfold(rx, |mut rx| async move {
        loop {
            match rx.recv().await {
                Ok(outcome) => {
                    let ev = if let Some(oc) = outcome {
                        Event::default()
                            .event("finished")
                            .data(json!({ "outcome": oc }).to_string())
                    } else {
                        let snap = json!(MEDIA_INFO_PROBER.snapshot(
                            &configured_ffprobe_path(),
                            configured_probe_enabled()
                        ))
                        .to_string();
                        Event::default().data(snap)
                    };
                    return Some((Ok(ev), rx));
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
            }
        }
    });
    Sse::new(init_stream.chain(updates)).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("hb"),
    )
}

async fn media_info_probes(
    State(state): State<AppState>,
    Query(q): Query<MediaInfoProbesQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let page = state
        .db
        .media_info_list_probes(
            q.limit.unwrap_or(25),
            q.offset.unwrap_or(0),
            q.outcome,
            q.path,
            q.kind,
            q.q,
        )
        .await?;
    Ok(ApiResponse::ok(page))
}

async fn media_info_files(
    State(state): State<AppState>,
    Query(q): Query<MediaInfoFilesQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let rel_filter = q.nzb.or(q.hash);
    let page = state
        .db
        .media_info_list_files(
            q.limit.unwrap_or(25),
            q.offset.unwrap_or(0),
            q.kind,
            q.origin,
            rel_filter,
            q.q,
        )
        .await?;
    Ok(ApiResponse::ok(page))
}

async fn media_info_run_probe(
    State(state): State<AppState>,
    Json(body): Json<ProbeRequest>,
) -> Result<impl IntoResponse, ServerError> {
    let res = MEDIA_INFO_PROBER.probe_url(&state.db, body).await?;
    Ok(ApiResponse::ok(res))
}

async fn media_info_share(State(state): State<AppState>) -> Response {
    if !aiostreams_core::community::start_share_stored(state.db.clone(), state.http.clone()) {
        return ServerError(ApiError::with_status(
            ErrorCode::BadRequest,
            409,
            "Already sending, or this instance does not share media info",
        ))
        .into_response();
    }
    (
        StatusCode::ACCEPTED,
        Json(json!({ "success": true, "data": { "started": true } })),
    )
        .into_response()
}

async fn fuse_status() -> impl IntoResponse {
    ApiResponse::ok(json!({
        "enabled": false,
        "state": "off",
        "mountPath": "/mnt/aiostreams",
        "allowOther": false,
        "available": false,
        "reason": "Native FUSE daemon is not enabled in this container",
        "arrMountDir": "/mnt/aiostreams",
    }))
}
