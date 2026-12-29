use chrono::{Duration as ChronoDuration, Utc};
use hmac::{Hmac, Mac};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::task;

use crate::config::GLOBAL_CONFIG;
use crate::crypto::{decrypt_string, encrypt_string, generate_uuid};
use crate::db::Database;
use crate::error::{ApiError, ErrorCode};
use crate::telemetry::{StreamBanRecord, STREAM_TRACKER};

fn to_unix_sec(ts: i64) -> i64 {
    if ts > 1_000_000_000_000 {
        ts / 1000
    } else {
        ts
    }
}

pub const MAX_PROFILES_PER_OWNER: usize = 20;
static SETTINGS_VERSION: AtomicU64 = AtomicU64::new(1);

pub fn ensure_tables(conn: &Connection) -> Result<(), ApiError> {
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS analytics_requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_ms INTEGER NOT NULL,
            uuid_hash TEXT NOT NULL,
            resource TEXT NOT NULL,
            ip_prefix TEXT NOT NULL,
            addons_json TEXT NOT NULL,
            services_json TEXT NOT NULL,
            formatter TEXT NOT NULL,
            error_stage TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_analytics_req_ts ON analytics_requests(ts_ms);
        CREATE INDEX IF NOT EXISTS idx_analytics_req_user ON analytics_requests(uuid_hash, ts_ms);

        CREATE TABLE IF NOT EXISTS analytics_addon_calls (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts_ms INTEGER NOT NULL,
            uuid_hash TEXT NOT NULL,
            preset_type TEXT NOT NULL,
            instance_hash TEXT NOT NULL,
            addon_name TEXT,
            status TEXT NOT NULL,
            latency_ms INTEGER NOT NULL,
            raw_count INTEGER NOT NULL,
            final_count INTEGER NOT NULL,
            error_kind TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_analytics_addon_ts ON analytics_addon_calls(ts_ms);

        CREATE TABLE IF NOT EXISTS stream_history (
            id TEXT PRIMARY KEY,
            transport TEXT NOT NULL,
            username TEXT NOT NULL,
            client_ip TEXT,
            target_key TEXT NOT NULL,
            filename TEXT,
            display_url TEXT,
            size INTEGER NOT NULL,
            bytes_served INTEGER NOT NULL,
            requests INTEGER NOT NULL,
            started_at INTEGER NOT NULL,
            last_seen_at INTEGER NOT NULL,
            ended_at INTEGER NOT NULL,
            end_reason TEXT NOT NULL,
            instance_id TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS stream_bans (
            id TEXT PRIMARY KEY,
            scope TEXT NOT NULL,
            username TEXT NOT NULL,
            target_key TEXT,
            reason TEXT,
            created_at INTEGER NOT NULL,
            created_by TEXT,
            expires_at INTEGER
        );

        CREATE TABLE IF NOT EXISTS config_profiles (
            id TEXT PRIMARY KEY,
            owner TEXT NOT NULL,
            uuid TEXT NOT NULL,
            encrypted_password TEXT NOT NULL,
            label TEXT NOT NULL,
            alias TEXT,
            needs_relink INTEGER NOT NULL DEFAULT 0,
            last_opened_at INTEGER,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_profiles_alias ON config_profiles(alias) WHERE alias IS NOT NULL;

        CREATE TABLE IF NOT EXISTS linked_accounts (
            id TEXT PRIMARY KEY,
            user_uuid TEXT NOT NULL,
            platform TEXT NOT NULL,
            label TEXT NOT NULL,
            identity TEXT,
            config_json TEXT NOT NULL,
            credentials_enc TEXT NOT NULL,
            manifest_urls_json TEXT NOT NULL,
            auto_push INTEGER NOT NULL DEFAULT 0,
            last_pushed_at INTEGER,
            last_status TEXT,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS client_agents (
            user_uuid TEXT NOT NULL,
            user_agent TEXT NOT NULL,
            first_seen INTEGER NOT NULL,
            last_seen INTEGER NOT NULL,
            requests INTEGER NOT NULL,
            PRIMARY KEY (user_uuid, user_agent)
        );

        CREATE TABLE IF NOT EXISTS app_reports (
            code TEXT PRIMARY KEY,
            platform TEXT NOT NULL,
            app_version TEXT,
            summary TEXT NOT NULL,
            details_json TEXT NOT NULL,
            origin TEXT,
            created_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS runtime_settings (
            key TEXT PRIMARY KEY,
            value_json TEXT NOT NULL,
            updated_by TEXT NOT NULL,
            updated_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS kv_dashboard_state (
            namespace TEXT NOT NULL,
            item_key TEXT NOT NULL,
            value_json TEXT NOT NULL,
            updated_at INTEGER NOT NULL,
            PRIMARY KEY (namespace, item_key)
        );

        CREATE TABLE IF NOT EXISTS blocklist_sources (
            id TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            name TEXT NOT NULL,
            url TEXT,
            enabled INTEGER NOT NULL DEFAULT 1,
            trust TEXT NOT NULL DEFAULT 'corroborate',
            refresh_seconds INTEGER NOT NULL DEFAULT 21600,
            last_checked INTEGER NOT NULL DEFAULT 0,
            last_updated INTEGER NOT NULL DEFAULT 0,
            status TEXT
        );

        CREATE TABLE IF NOT EXISTS blocklist_entries (
            source_id TEXT NOT NULL,
            release_key TEXT NOT NULL,
            kind TEXT NOT NULL,
            verdict TEXT NOT NULL,
            reason TEXT,
            updated_at INTEGER NOT NULL,
            PRIMARY KEY (source_id, release_key)
        );

        CREATE TABLE IF NOT EXISTS blocklist_overrides (
            release_key TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            action TEXT NOT NULL,
            reason TEXT,
            created_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS blocklist_targets (
            id TEXT PRIMARY KEY,
            provider TEXT NOT NULL,
            name TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            interval_seconds INTEGER NOT NULL DEFAULT 21600,
            last_pushed INTEGER NOT NULL DEFAULT 0,
            last_checked INTEGER NOT NULL DEFAULT 0,
            status TEXT,
            error TEXT,
            config_enc TEXT NOT NULL,
            artifacts_json TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS media_info (
            release_key TEXT NOT NULL,
            file TEXT NOT NULL,
            origin TEXT NOT NULL DEFAULT 'local',
            kind TEXT NOT NULL DEFAULT 'torrent',
            release_files INTEGER NOT NULL DEFAULT 1,
            size INTEGER,
            title TEXT,
            info_json TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1,
            listed INTEGER NOT NULL DEFAULT 1,
            created_at INTEGER NOT NULL,
            updated_at INTEGER NOT NULL,
            PRIMARY KEY (release_key, file, origin)
        );
        CREATE INDEX IF NOT EXISTS idx_media_info_origin ON media_info(origin, created_at);

        CREATE TABLE IF NOT EXISTS media_info_probes (
            id TEXT PRIMARY KEY,
            release_key TEXT NOT NULL,
            file TEXT NOT NULL,
            path TEXT NOT NULL,
            kind TEXT NOT NULL,
            reader TEXT NOT NULL,
            outcome TEXT NOT NULL,
            error TEXT,
            queued_at INTEGER NOT NULL,
            started_at INTEGER,
            finished_at INTEGER NOT NULL,
            read_ms INTEGER NOT NULL,
            bytes_read INTEGER NOT NULL,
            tracks INTEGER
        );
        CREATE INDEX IF NOT EXISTS idx_media_info_probes_finished ON media_info_probes(finished_at DESC);

        CREATE TABLE IF NOT EXISTS engine_library (
            id TEXT NOT NULL,
            kind TEXT NOT NULL,
            name TEXT NOT NULL,
            category TEXT,
            origin TEXT NOT NULL DEFAULT 'dashboard',
            state TEXT NOT NULL DEFAULT 'ready',
            fail_reason TEXT,
            owner TEXT,
            release_key TEXT,
            source_url TEXT,
            magnet TEXT,
            is_private INTEGER NOT NULL DEFAULT 0,
            kept INTEGER NOT NULL DEFAULT 0,
            protected INTEGER NOT NULL DEFAULT 0,
            hidden INTEGER NOT NULL DEFAULT 0,
            client_added INTEGER NOT NULL DEFAULT 0,
            total_size INTEGER NOT NULL DEFAULT 0,
            added_at INTEGER NOT NULL,
            last_used_at INTEGER NOT NULL,
            PRIMARY KEY (kind, id)
        );
        CREATE INDEX IF NOT EXISTS idx_engine_lib_kind_added ON engine_library(kind, added_at DESC);

        CREATE TABLE IF NOT EXISTS engine_library_files (
            kind TEXT NOT NULL,
            job_id TEXT NOT NULL,
            file_index INTEGER NOT NULL,
            path TEXT NOT NULL,
            name TEXT NOT NULL,
            size INTEGER NOT NULL DEFAULT 0,
            media_url TEXT,
            segments_json TEXT,
            PRIMARY KEY (kind, job_id, file_index)
        );
        ",
    )
    .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))
}

pub fn hmac_uuid(uuid: &str) -> String {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&GLOBAL_CONFIG.secret_key)
        .expect("HMAC key accepts any size");
    mac.update(uuid.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

pub fn anonymise_ip(raw_ip: &str) -> String {
    let ip = raw_ip.trim();
    if let Some((a, rest)) = ip.split_once('.') {
        if let Some((b, rest2)) = rest.split_once('.') {
            if let Some((c, _)) = rest2.split_once('.') {
                return format!("{a}.{b}.{c}.0");
            }
        }
    }
    if ip.contains(':') {
        let parts: Vec<&str> = ip.split(':').take(3).collect();
        return format!("{}::", parts.join(":"));
    }
    "0.0.0.0".to_string()
}

fn db_err<E: std::fmt::Display>(e: E) -> ApiError {
    ApiError::with_message(ErrorCode::DatabaseError, e.to_string())
}

fn range_since_ms(range: &str) -> i64 {
    let now = Utc::now().timestamp_millis();
    match range {
        "24h" => now - 86_400_000,
        "7d" => now - 7 * 86_400_000,
        "30d" => now - 30 * 86_400_000,
        "all" => 0,
        _ => now - 7 * 86_400_000,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddonAnalyticsSample {
    pub preset_type: String,
    pub instance_hash: String,
    pub addon_name: Option<String>,
    pub status: String,
    pub latency_ms: u64,
    pub raw_count: usize,
    pub final_count: usize,
    pub error_kind: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamHistoryItem {
    pub id: String,
    pub transport: String,
    pub username: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_ip: Option<String>,
    pub target_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_url: Option<String>,
    pub size: u64,
    pub bytes_served: u64,
    pub requests: u64,
    pub started_at: i64,
    pub last_seen_at: i64,
    pub ended_at: i64,
    pub end_reason: String,
    pub instance_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigProfileItem {
    pub id: String,
    pub uuid: String,
    pub label: String,
    pub alias: Option<String>,
    pub needs_relink: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_opened_at: Option<i64>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientAgentItem {
    pub user_agent: String,
    pub first_seen: i64,
    pub last_seen: i64,
    pub requests: u64,
}

pub type EngineLibraryFileTuple = (String, String, u64, Option<String>, Option<String>);

impl Database {
    async fn run_db<F, R>(&self, f: F) -> Result<R, ApiError>
    where
        F: FnOnce(&Connection) -> Result<R, ApiError> + Send + 'static,
        R: Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        task::spawn_blocking(move || {
            let guard = conn.lock().map_err(db_err)?;
            f(&guard)
        })
        .await
        .map_err(db_err)?
    }

    // ------------------------------------------------------------------------
    // Analytics & Client Agents
    // ------------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    pub async fn record_request_analytics(
        &self,
        uuid: Option<&str>,
        resource: &str,
        client_ip: &str,
        user_agent: Option<&str>,
        addons: Vec<String>,
        services: Vec<String>,
        formatter: String,
        addon_samples: Vec<AddonAnalyticsSample>,
        error_stage: Option<String>,
    ) {
        if !GLOBAL_CONFIG.analytics_enabled {
            return;
        }
        let now = Utc::now().timestamp_millis();
        let raw_uuid = uuid.map(|s| s.to_string());
        let uuid_hash = uuid.map(hmac_uuid).unwrap_or_else(|| "public".to_string());
        let res_s = resource.to_string();
        let ip_prefix = anonymise_ip(client_ip);
        let ua = user_agent.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        let addons_json = serde_json::to_string(&addons).unwrap_or_else(|_| "[]".to_string());
        let services_json = serde_json::to_string(&services).unwrap_or_else(|_| "[]".to_string());

        let _ = self
            .run_db(move |c| {
                c.execute(
                    "INSERT INTO analytics_requests (ts_ms, uuid_hash, resource, ip_prefix, addons_json, services_json, formatter, error_stage) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                    params![now, uuid_hash, res_s, ip_prefix, addons_json, services_json, formatter, error_stage],
                )
                .map_err(db_err)?;
                for s in addon_samples {
                    c.execute(
                        "INSERT INTO analytics_addon_calls (ts_ms, uuid_hash, preset_type, instance_hash, addon_name, status, latency_ms, raw_count, final_count, error_kind) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
                        params![
                            now,
                            uuid_hash,
                            s.preset_type,
                            s.instance_hash,
                            s.addon_name,
                            s.status,
                            s.latency_ms as i64,
                            s.raw_count as i64,
                            s.final_count as i64,
                            s.error_kind
                        ],
                    )
                    .map_err(db_err)?;
                }
                if let (Some(u), Some(agent)) = (raw_uuid, ua) {
                    c.execute(
                        "INSERT INTO client_agents (user_uuid, user_agent, first_seen, last_seen, requests)
                         VALUES (?1, ?2, ?3, ?3, 1)
                         ON CONFLICT(user_uuid, user_agent) DO UPDATE SET last_seen = ?3, requests = requests + 1",
                        params![u, agent, now],
                    )
                    .map_err(db_err)?;
                }
                Ok(())
            })
            .await;
    }

    pub async fn list_client_agents(&self, uuid: &str) -> Result<Vec<ClientAgentItem>, ApiError> {
        let u = uuid.to_string();
        self.run_db(move |c| {
            let mut stmt = c
                .prepare("SELECT user_agent, first_seen, last_seen, requests FROM client_agents WHERE user_uuid = ?1 ORDER BY last_seen DESC LIMIT 100")
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![u], |row| {
                    Ok(ClientAgentItem {
                        user_agent: row.get(0)?,
                        first_seen: row.get(1)?,
                        last_seen: row.get(2)?,
                        requests: row.get::<_, i64>(3)?.max(0) as u64,
                    })
                })
                .map_err(db_err)?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r.map_err(db_err)?);
            }
            Ok(out)
        })
        .await
    }

    pub async fn analytics_overview(&self) -> Result<Value, ApiError> {
        let now = Utc::now();
        let d1_iso = (now - ChronoDuration::days(1)).to_rfc3339();
        let d7_iso = (now - ChronoDuration::days(7)).to_rfc3339();
        let d30_iso = (now - ChronoDuration::days(30)).to_rfc3339();
        let d1_ms = (now - ChronoDuration::days(1)).timestamp_millis();
        let d7_ms = (now - ChronoDuration::days(7)).timestamp_millis();

        self.run_db(move |c| {
            let total_users: i64 = c
                .query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0))
                .unwrap_or(0);
            let new_1: i64 = c
                .query_row("SELECT COUNT(*) FROM users WHERE created_at >= ?1", params![d1_iso], |r| r.get(0))
                .unwrap_or(0);
            let new_7: i64 = c
                .query_row("SELECT COUNT(*) FROM users WHERE created_at >= ?1", params![d7_iso], |r| r.get(0))
                .unwrap_or(0);
            let new_30: i64 = c
                .query_row("SELECT COUNT(*) FROM users WHERE created_at >= ?1", params![d30_iso], |r| r.get(0))
                .unwrap_or(0);
            let active_1: i64 = c
                .query_row("SELECT COUNT(DISTINCT uuid_hash) FROM analytics_requests WHERE ts_ms >= ?1 AND uuid_hash != 'public'", params![d1_ms], |r| r.get(0))
                .unwrap_or(0);
            let active_7: i64 = c
                .query_row("SELECT COUNT(DISTINCT uuid_hash) FROM analytics_requests WHERE ts_ms >= ?1 AND uuid_hash != 'public'", params![d7_ms], |r| r.get(0))
                .unwrap_or(0);
            let req_24h: i64 = c
                .query_row("SELECT COUNT(*) FROM analytics_requests WHERE ts_ms >= ?1", params![d1_ms], |r| r.get(0))
                .unwrap_or(0);

            Ok(json!({
                "totalUsers": total_users,
                "newUsers": { "d1": new_1, "d7": new_7, "d30": new_30 },
                "activeUsers": { "d1": active_1, "d7": active_7 },
                "requests24h": req_24h,
            }))
        })
        .await
    }

    pub async fn analytics_users(&self, range: &str) -> Result<Value, ApiError> {
        let since = range_since_ms(range);
        self.run_db(move |c| {
            let mut stmt = c
                .prepare("SELECT substr(created_at, 1, 10) AS day, COUNT(*) FROM users GROUP BY day ORDER BY day ASC LIMIT 90")
                .map_err(db_err)?;
            let mut cumulative = 0i64;
            let mut growth = Vec::new();
            let rows = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
                .map_err(db_err)?;
            for item in rows {
                let (day, new_count) = item.map_err(db_err)?;
                cumulative += new_count;
                growth.push(json!({ "day": day, "new": new_count, "total": cumulative }));
            }

            let mut top_stmt = c
                .prepare("SELECT uuid_hash, COUNT(*) AS cnt FROM analytics_requests WHERE ts_ms >= ?1 GROUP BY uuid_hash ORDER BY cnt DESC LIMIT 25")
                .map_err(db_err)?;
            let mut top_users = Vec::new();
            let top_rows = top_stmt
                .query_map(params![since], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
                .map_err(db_err)?;
            for item in top_rows {
                let (uuid_hash, cnt) = item.map_err(db_err)?;
                top_users.push(json!({ "uuidHash": uuid_hash, "requests": cnt }));
            }

            Ok(json!({ "growth": growth, "topUsers": top_users }))
        })
        .await
    }

    pub async fn analytics_user_activity(&self, uuid_hash: &str, range: &str) -> Result<Value, ApiError> {
        let since = range_since_ms(range);
        let uh = uuid_hash.to_string();
        self.run_db(move |c| {
            let mut r_stmt = c
                .prepare("SELECT resource, COUNT(*) FROM analytics_requests WHERE uuid_hash = ?1 AND ts_ms >= ?2 GROUP BY resource ORDER BY COUNT(*) DESC")
                .map_err(db_err)?;
            let resources: Vec<Value> = r_stmt
                .query_map(params![uh, since], |r| {
                    Ok(json!({ "resource": r.get::<_, String>(0)?, "count": r.get::<_, i64>(1)? }))
                })
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();

            let mut ip_stmt = c
                .prepare("SELECT ip_prefix, COUNT(*), MAX(ts_ms) FROM analytics_requests WHERE uuid_hash = ?1 AND ts_ms >= ?2 GROUP BY ip_prefix ORDER BY COUNT(*) DESC LIMIT 25")
                .map_err(db_err)?;
            let ips: Vec<Value> = ip_stmt
                .query_map(params![uh, since], |r| {
                    Ok(json!({
                        "ipPrefix": r.get::<_, String>(0)?,
                        "count": r.get::<_, i64>(1)?,
                        "lastSeen": r.get::<_, i64>(2)?,
                    }))
                })
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();

            Ok(json!({ "resources": resources, "ips": ips }))
        })
        .await
    }

    pub async fn analytics_requests(&self, range: &str) -> Result<Value, ApiError> {
        let since = range_since_ms(range);
        let hourly = range == "24h";
        self.run_db(move |c| {
            let mut stmt = c
                .prepare("SELECT ts_ms, resource FROM analytics_requests WHERE ts_ms >= ?1 ORDER BY ts_ms ASC")
                .map_err(db_err)?;
            let mut by_bucket: BTreeMap<String, HashMap<String, i64>> = BTreeMap::new();
            let mut resources = HashSet::new();
            let rows = stmt
                .query_map(params![since], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
                .map_err(db_err)?;
            for row in rows {
                let (ts_ms, res) = row.map_err(db_err)?;
                resources.insert(res.clone());
                let dt = chrono::DateTime::<Utc>::from_timestamp_millis(ts_ms).unwrap_or_else(Utc::now);
                let bucket = if hourly {
                    dt.format("%Y-%m-%d %H:00").to_string()
                } else {
                    dt.format("%Y-%m-%d").to_string()
                };
                *by_bucket.entry(bucket).or_default().entry(res).or_insert(0) += 1;
            }
            let mut res_list: Vec<String> = resources.into_iter().collect();
            res_list.sort();
            let series: Vec<Value> = by_bucket
                .into_iter()
                .map(|(day, counts)| {
                    let mut map = serde_json::Map::new();
                    map.insert("day".to_string(), json!(day));
                    for r in &res_list {
                        map.insert(r.clone(), json!(counts.get(r).copied().unwrap_or(0)));
                    }
                    Value::Object(map)
                })
                .collect();
            Ok(json!({ "resources": res_list, "series": series }))
        })
        .await
    }

    pub async fn analytics_addons(&self, range: &str) -> Result<Value, ApiError> {
        let since = range_since_ms(range);
        self.run_db(move |c| {
            let mut stmt = c
                .prepare("SELECT preset_type, status, latency_ms, error_kind FROM analytics_addon_calls WHERE ts_ms >= ?1")
                .map_err(db_err)?;
            #[derive(Default)]
            struct Agg {
                reqs: u64,
                errs: u64,
                lat_sum: u64,
                kinds: HashMap<String, u64>,
            }
            let mut by_preset: HashMap<String, Agg> = HashMap::new();
            let mut total = 0u64;
            let mut custom_endpoints = 0u64;
            let rows = stmt
                .query_map(params![since], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?.max(0) as u64,
                        r.get::<_, Option<String>>(3)?,
                    ))
                })
                .map_err(db_err)?;
            for item in rows {
                let (preset, status, lat, kind) = item.map_err(db_err)?;
                total += 1;
                if preset == "custom" {
                    custom_endpoints += 1;
                }
                let e = by_preset.entry(preset).or_default();
                e.reqs += 1;
                e.lat_sum += lat;
                if status == "error" {
                    e.errs += 1;
                    let k = kind.unwrap_or_else(|| "error".to_string());
                    *e.kinds.entry(k).or_insert(0) += 1;
                }
            }
            let mut addons: Vec<Value> = by_preset
                .into_iter()
                .map(|(preset_id, agg)| {
                    json!({
                        "presetId": preset_id,
                        "requests": agg.reqs,
                        "share": if total > 0 { agg.reqs as f64 / total as f64 } else { 0.0 },
                        "errors": agg.errs,
                        "errorRate": if agg.reqs > 0 { agg.errs as f64 / agg.reqs as f64 } else { 0.0 },
                        "errorKinds": agg.kinds,
                        "avgLatencyMs": agg.lat_sum.checked_div(agg.reqs),
                    })
                })
                .collect();
            addons.sort_by_key(|a| std::cmp::Reverse(a.get("requests").and_then(|v| v.as_u64()).unwrap_or(0)));
            Ok(json!({ "total": total, "customEndpoints": custom_endpoints, "addons": addons }))
        })
        .await
    }

    pub async fn analytics_features(&self, range: &str) -> Result<Value, ApiError> {
        let since = range_since_ms(range);
        self.run_db(move |c| {
            let mut stmt = c
                .prepare("SELECT ts_ms, uuid_hash, addons_json, services_json, formatter FROM analytics_requests WHERE ts_ms >= ?1")
                .map_err(db_err)?;
            let mut svc_users: HashMap<String, HashSet<String>> = HashMap::new();
            let mut fmt_users: HashMap<String, HashSet<String>> = HashMap::new();
            let mut preset_users: HashMap<String, HashSet<String>> = HashMap::new();
            let mut svc_day_users: BTreeMap<(String, String), HashSet<String>> = BTreeMap::new();

            let rows = stmt
                .query_map(params![since], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })
                .map_err(db_err)?;
            for item in rows {
                let (ts_ms, uh, addons_j, svcs_j, fmt) = item.map_err(db_err)?;
                let day = chrono::DateTime::<Utc>::from_timestamp_millis(ts_ms)
                    .unwrap_or_else(Utc::now)
                    .format("%Y-%m-%d")
                    .to_string();
                if !fmt.is_empty() {
                    fmt_users.entry(fmt).or_default().insert(uh.clone());
                }
                if let Ok(svcs) = serde_json::from_str::<Vec<String>>(&svcs_j) {
                    for s in svcs {
                        svc_users.entry(s.clone()).or_default().insert(uh.clone());
                        svc_day_users.entry((day.clone(), s)).or_default().insert(uh.clone());
                    }
                }
                if let Ok(presets) = serde_json::from_str::<Vec<String>>(&addons_j) {
                    for p in presets {
                        preset_users.entry(p).or_default().insert(uh.clone());
                    }
                }
            }

            let to_sorted = |m: HashMap<String, HashSet<String>>| -> Vec<Value> {
                let mut v: Vec<(String, usize)> = m.into_iter().map(|(k, s)| (k, s.len())).collect();
                v.sort_by_key(|a| std::cmp::Reverse(a.1));
                v.into_iter().map(|(k, count)| json!({ "key": k, "count": count })).collect()
            };
            let service_series: Vec<Value> = svc_day_users
                .into_iter()
                .map(|((day, key), set)| json!({ "day": day, "key": key, "count": set.len() }))
                .collect();

            Ok(json!({
                "service": to_sorted(svc_users),
                "formatter": to_sorted(fmt_users),
                "preset": to_sorted(preset_users),
                "serviceSeries": service_series,
            }))
        })
        .await
    }

    pub async fn user_analytics_breakdown(&self, uuid: &str, range: &str) -> Result<Value, ApiError> {
        let since = range_since_ms(range);
        let uh = hmac_uuid(uuid);
        let r_str = if range == "24h" { "24h" } else { "7d" };
        let window_ms = if r_str == "24h" { 86_400_000i64 } else { 7 * 86_400_000i64 };
        self.run_db(move |c| {
            let total_reqs: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM analytics_requests WHERE uuid_hash = ?1 AND ts_ms >= ?2",
                    params![uh, since],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            let mut stmt = c
                .prepare("SELECT preset_type, instance_hash, addon_name, status, latency_ms, raw_count, final_count FROM analytics_addon_calls WHERE uuid_hash = ?1 AND ts_ms >= ?2")
                .map_err(db_err)?;
            #[derive(Default)]
            struct AddonAgg {
                name: Option<String>,
                ok: u64,
                err: u64,
                empty: u64,
                lat_sum: u64,
                raw_sum: u64,
                final_sum: u64,
            }
            let mut map: HashMap<(String, String), AddonAgg> = HashMap::new();
            let mut final_total = 0u64;
            let rows = stmt
                .query_map(params![uh, since], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?.max(0) as u64,
                        r.get::<_, i64>(5)?.max(0) as u64,
                        r.get::<_, i64>(6)?.max(0) as u64,
                    ))
                })
                .map_err(db_err)?;
            for item in rows {
                let (pt, ih, an, st, lat, rc, fc) = item.map_err(db_err)?;
                final_total += fc;
                let e = map.entry((pt, ih)).or_default();
                if an.is_some() {
                    e.name = an;
                }
                match st.as_str() {
                    "ok" => e.ok += 1,
                    "error" => e.err += 1,
                    _ => e.empty += 1,
                }
                e.lat_sum += lat;
                e.raw_sum += rc;
                e.final_sum += fc;
            }
            let per_addon: Vec<Value> = map
                .into_iter()
                .map(|((pt, ih), agg)| {
                    let reqs = (agg.ok + agg.err + agg.empty).max(1);
                    json!({
                        "presetType": pt,
                        "instanceHash": ih,
                        "addonName": agg.name,
                        "requests": reqs,
                        "status": { "ok": agg.ok, "error": agg.err, "empty": agg.empty },
                        "avgLatencyMs": Some(agg.lat_sum / reqs),
                        "avgRawCount": agg.raw_sum as f64 / reqs as f64,
                        "avgFinalContribution": agg.final_sum as f64 / reqs as f64,
                        "finalShare": if final_total > 0 { agg.final_sum as f64 / final_total as f64 } else { 0.0 },
                        "cutOffRate": 0.0,
                        "errorRate": agg.err as f64 / reqs as f64,
                        "emptyRate": agg.empty as f64 / reqs as f64,
                        "redundant": agg.final_sum == 0 && agg.raw_sum > 0,
                        "slow": (agg.lat_sum / reqs) > 4000,
                    })
                })
                .collect();

            Ok(json!({
                "range": r_str,
                "windowMs": window_ms,
                "generatedAt": Utc::now().timestamp_millis(),
                "totals": {
                    "requests": total_reqs,
                    "finalCountAvg": if total_reqs > 0 { final_total as f64 / total_reqs as f64 } else { 0.0 },
                    "cutOffRate": 0.0,
                    "errorRate": 0.0,
                    "mergedRequests": total_reqs,
                },
                "perAddon": per_addon,
                "perService": [],
                "latencyLeaderboard": [],
            }))
        })
        .await
    }

    pub async fn prune_analytics_older_than(&self, days: i64) -> Result<usize, ApiError> {
        let cutoff = (Utc::now() - ChronoDuration::days(days)).timestamp_millis();
        self.run_db(move |c| {
            let a = c
                .execute("DELETE FROM analytics_requests WHERE ts_ms < ?1", params![cutoff])
                .map_err(db_err)?;
            let b = c
                .execute("DELETE FROM analytics_addon_calls WHERE ts_ms < ?1", params![cutoff])
                .map_err(db_err)?;
            let s = c
                .execute("DELETE FROM stream_history WHERE ended_at < ?1", params![cutoff])
                .map_err(db_err)?;
            Ok(a + b + s)
        })
        .await
    }

    // ------------------------------------------------------------------------
    // Streams History, Bandwidth, Bans
    // ------------------------------------------------------------------------

    pub async fn record_stream_history(&self, item: StreamHistoryItem) {
        let _ = self
            .run_db(move |c| {
                c.execute(
                    "INSERT OR REPLACE INTO stream_history (id, transport, username, client_ip, target_key, filename, display_url, size, bytes_served, requests, started_at, last_seen_at, ended_at, end_reason, instance_id)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
                    params![
                        item.id, item.transport, item.username, item.client_ip, item.target_key,
                        item.filename, item.display_url, item.size as i64, item.bytes_served as i64,
                        item.requests as i64, item.started_at, item.last_seen_at, item.ended_at,
                        item.end_reason, item.instance_id
                    ],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await;
    }

    pub async fn list_stream_history(
        &self,
        limit: usize,
        offset: usize,
        username: Option<String>,
        transport: Option<String>,
        search: Option<String>,
    ) -> Result<Value, ApiError> {
        self.run_db(move |c| {
            let mut stmt = c
                .prepare("SELECT id, transport, username, client_ip, target_key, filename, display_url, size, bytes_served, requests, started_at, last_seen_at, ended_at, end_reason, instance_id FROM stream_history ORDER BY ended_at DESC LIMIT 1000")
                .map_err(db_err)?;
            let mut all = Vec::new();
            let rows = stmt
                .query_map([], |r| {
                    Ok(StreamHistoryItem {
                        id: r.get(0)?,
                        transport: r.get(1)?,
                        username: r.get(2)?,
                        client_ip: r.get(3)?,
                        target_key: r.get(4)?,
                        filename: r.get(5)?,
                        display_url: r.get(6)?,
                        size: r.get::<_, i64>(7)?.max(0) as u64,
                        bytes_served: r.get::<_, i64>(8)?.max(0) as u64,
                        requests: r.get::<_, i64>(9)?.max(0) as u64,
                        started_at: r.get(10)?,
                        last_seen_at: r.get(11)?,
                        ended_at: r.get(12)?,
                        end_reason: r.get(13)?,
                        instance_id: r.get(14)?,
                    })
                })
                .map_err(db_err)?;
            for item in rows {
                let row = item.map_err(db_err)?;
                if let Some(ref u) = username {
                    if row.username != *u {
                        continue;
                    }
                }
                if let Some(ref t) = transport {
                    if row.transport != *t {
                        continue;
                    }
                }
                if let Some(ref q) = search {
                    let ql = q.to_ascii_lowercase();
                    let hay = format!(
                        "{} {} {} {}",
                        row.username,
                        row.filename.as_deref().unwrap_or(""),
                        row.target_key,
                        row.display_url.as_deref().unwrap_or("")
                    )
                    .to_ascii_lowercase();
                    if !hay.contains(&ql) {
                        continue;
                    }
                }
                all.push(row);
            }
            let total = all.len();
            let entries: Vec<StreamHistoryItem> = all.into_iter().skip(offset).take(limit.clamp(1, 200)).collect();
            Ok(json!({ "entries": entries, "total": total }))
        })
        .await
    }

    pub async fn delete_stream_history(&self, ids: Option<Vec<String>>) -> Result<usize, ApiError> {
        self.run_db(move |c| match ids {
            None => c.execute("DELETE FROM stream_history", []).map_err(db_err),
            Some(list) => {
                let mut total = 0;
                for id in list {
                    total += c
                        .execute("DELETE FROM stream_history WHERE id = ?1", params![id])
                        .map_err(db_err)?;
                }
                Ok(total)
            }
        })
        .await
    }

    pub async fn bandwidth_overview(&self, window: &str) -> Result<Value, ApiError> {
        let now = Utc::now().timestamp_millis();
        let (since_ms, bucket_ms) = match window {
            "24h" => (now - 86_400_000, 3_600_000i64),
            "7d" => (now - 7 * 86_400_000, 86_400_000i64),
            _ => (now - 30 * 86_400_000, 86_400_000i64),
        };
        let win_str = window.to_string();
        let period_start = now - 30 * 86_400_000;
        self.run_db(move |c| {
            let mut stmt = c
                .prepare("SELECT transport, username, bytes_served, started_at FROM stream_history WHERE ended_at >= ?1")
                .map_err(db_err)?;
            let mut total = 0u64;
            let mut usenet_bytes = 0u64;
            let mut proxy_bytes = 0u64;
            let mut by_user: HashMap<String, u64> = HashMap::new();
            let mut series_map: BTreeMap<i64, u64> = BTreeMap::new();
            let mut user_series: HashMap<String, BTreeMap<i64, u64>> = HashMap::new();

            let rows = stmt
                .query_map(params![since_ms], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?.max(0) as u64,
                        r.get::<_, i64>(3)?,
                    ))
                })
                .map_err(db_err)?;
            for item in rows {
                let (tr, user, bytes, started) = item.map_err(db_err)?;
                total += bytes;
                if tr == "usenet" {
                    usenet_bytes += bytes;
                } else {
                    proxy_bytes += bytes;
                }
                *by_user.entry(user.clone()).or_insert(0) += bytes;
                let b = (started / bucket_ms) * bucket_ms;
                *series_map.entry(b).or_insert(0) += bytes;
                *user_series.entry(user).or_default().entry(b).or_insert(0) += bytes;
            }
            let by_user_arr: Vec<Value> = by_user
                .into_iter()
                .map(|(username, bytes)| {
                    json!({
                        "username": username,
                        "bytes": bytes,
                        "limit": 0,
                        "connectionLimit": GLOBAL_CONFIG.proxy_connection_limit,
                    })
                })
                .collect();
            let series: Vec<Value> = series_map
                .into_iter()
                .map(|(b, bytes)| json!({ "bucketMs": b, "bytes": bytes }))
                .collect();
            let series_by_user: Vec<Value> = user_series
                .into_iter()
                .map(|(username, m)| {
                    let s: Vec<Value> = m.into_iter().map(|(b, bytes)| json!({ "bucketMs": b, "bytes": bytes })).collect();
                    json!({ "username": username, "series": s })
                })
                .collect();

            Ok(json!({
                "window": win_str,
                "generatedAt": now,
                "sinceMs": since_ms,
                "bucketMs": bucket_ms,
                "periodStart": period_start,
                "periodMode": "rolling",
                "total": total,
                "byTransport": { "usenet": usenet_bytes, "proxy": proxy_bytes },
                "byUser": by_user_arr,
                "series": series,
                "seriesByUser": series_by_user,
                "globalLimit": GLOBAL_CONFIG.proxy_bandwidth_limit,
                "periodTotal": total,
            }))
        })
        .await
    }

    pub async fn sync_stream_bans(&self) -> Result<(), ApiError> {
        let now = Utc::now().timestamp_millis();
        let list = self
            .run_db(move |c| {
                let _ = c.execute("DELETE FROM stream_bans WHERE expires_at IS NOT NULL AND expires_at <= ?1", params![now]);
                let mut stmt = c
                    .prepare("SELECT id, scope, username, target_key, reason, created_at, created_by, expires_at FROM stream_bans ORDER BY created_at DESC")
                    .map_err(db_err)?;
                let rows = stmt
                    .query_map([], |r| {
                        Ok(StreamBanRecord {
                            id: r.get(0)?,
                            scope: r.get(1)?,
                            username: r.get(2)?,
                            target_key: r.get(3)?,
                            reason: r.get(4)?,
                            created_at: r.get(5)?,
                            created_by: r.get(6)?,
                            expires_at: r.get(7)?,
                        })
                    })
                    .map_err(db_err)?;
                let mut out = Vec::new();
                for r in rows {
                    out.push(r.map_err(db_err)?);
                }
                Ok(out)
            })
            .await?;
        STREAM_TRACKER.load_bans(list);
        Ok(())
    }

    pub async fn create_stream_ban(&self, ban: StreamBanRecord) -> Result<StreamBanRecord, ApiError> {
        let b = ban.clone();
        self.run_db(move |c| {
            c.execute(
                "INSERT INTO stream_bans (id, scope, username, target_key, reason, created_at, created_by, expires_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                params![b.id, b.scope, b.username, b.target_key, b.reason, b.created_at, b.created_by, b.expires_at],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await?;
        STREAM_TRACKER.insert_ban(ban.clone());
        Ok(ban)
    }

    pub async fn lift_stream_ban(&self, id: &str) -> Result<bool, ApiError> {
        let id_s = id.to_string();
        let n = self
            .run_db(move |c| c.execute("DELETE FROM stream_bans WHERE id = ?1", params![id_s]).map_err(db_err))
            .await?;
        let removed_mem = STREAM_TRACKER.remove_ban(id);
        Ok(n > 0 || removed_mem)
    }

    // ------------------------------------------------------------------------
    // Admin Users Browser (/dashboard/users)
    // ------------------------------------------------------------------------

    pub async fn admin_list_users(
        &self,
        page: usize,
        limit: usize,
        q: Option<String>,
        sort: &str,
        dir: &str,
    ) -> Result<Value, ApiError> {
        let p = page.max(1);
        let lim = limit.clamp(1, 100);
        let offset = (p - 1) * lim;
        let sort_col = match sort {
            "updated_at" | "updatedAt" => "updated_at",
            "accessed_at" | "accessedAt" | "last_accessed_at" => "last_accessed_at",
            "uuid" => "uuid",
            _ => "created_at",
        }
        .to_string();
        let sort_dir = if dir.eq_ignore_ascii_case("asc") { "ASC" } else { "DESC" }.to_string();
        let d1_ms = (Utc::now() - ChronoDuration::days(1)).timestamp_millis();

        self.run_db(move |c| {
            let mut stmt = c
                .prepare(&format!(
                    "SELECT uuid, created_at, updated_at, last_accessed_at FROM users ORDER BY {sort_col} {sort_dir}"
                ))
                .map_err(db_err)?;
            let mut all = Vec::new();
            let q_lower = q.as_ref().map(|s| s.to_ascii_lowercase());
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                })
                .map_err(db_err)?;
            for item in rows {
                let (uuid, created_at, updated_at, accessed_at) = item.map_err(db_err)?;
                if let Some(ref ql) = q_lower {
                    if !uuid.to_ascii_lowercase().contains(ql) {
                        continue;
                    }
                }
                let uh = hmac_uuid(&uuid);
                let requests_24h: i64 = c
                    .query_row(
                        "SELECT COUNT(*) FROM analytics_requests WHERE uuid_hash = ?1 AND ts_ms >= ?2",
                        params![uh, d1_ms],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                all.push(json!({
                    "uuid": uuid,
                    "createdAt": created_at,
                    "updatedAt": updated_at,
                    "accessedAt": accessed_at,
                    "requests24h": requests_24h,
                }));
            }
            let total = all.len();
            let pages = total.div_ceil(lim).max(1);
            let items: Vec<Value> = all.into_iter().skip(offset).take(lim).collect();
            Ok(json!({
                "items": items,
                "total": total,
                "page": p,
                "limit": lim,
                "pages": pages,
            }))
        })
        .await
    }

    pub async fn admin_get_user(&self, uuid: &str) -> Result<Option<Value>, ApiError> {
        let u = uuid.to_string();
        let d1_ms = (Utc::now() - ChronoDuration::days(1)).timestamp_millis();
        self.run_db(move |c| {
            let row = c
                .query_row(
                    "SELECT uuid, created_at, updated_at, last_accessed_at FROM users WHERE uuid = ?1",
                    params![u],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                        ))
                    },
                )
                .optional()
                .map_err(db_err)?;
            let Some((uuid, created_at, updated_at, accessed_at)) = row else {
                return Ok(None);
            };
            let uh = hmac_uuid(&uuid);
            let requests_24h: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM analytics_requests WHERE uuid_hash = ?1 AND ts_ms >= ?2",
                    params![uh, d1_ms],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            let mut err_stmt = c
                .prepare("SELECT error_stage, COUNT(*) FROM analytics_requests WHERE uuid_hash = ?1 AND error_stage IS NOT NULL GROUP BY error_stage ORDER BY COUNT(*) DESC LIMIT 20")
                .map_err(db_err)?;
            let stages: Vec<Value> = err_stmt
                .query_map(params![uh], |r| {
                    Ok(json!({ "stage": r.get::<_, String>(0)?, "count": r.get::<_, i64>(1)? }))
                })
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();

            Ok(Some(json!({
                "uuid": uuid,
                "createdAt": created_at,
                "updatedAt": updated_at,
                "accessedAt": accessed_at,
                "requests24h": requests_24h,
                "recentErrorStages": stages,
            })))
        })
        .await
    }

    pub async fn admin_delete_user(&self, uuid: &str) -> Result<bool, ApiError> {
        let u = uuid.to_string();
        self.run_db(move |c| {
            let n = c.execute("DELETE FROM users WHERE uuid = ?1", params![u]).map_err(db_err)?;
            let _ = c.execute("DELETE FROM config_sessions WHERE uuid = ?1", params![u]);
            let _ = c.execute("DELETE FROM config_profiles WHERE uuid = ?1", params![u]);
            let _ = c.execute("DELETE FROM client_agents WHERE user_uuid = ?1", params![u]);
            Ok(n > 0)
        })
        .await
    }

    pub async fn admin_bulk_delete_users(
        &self,
        uuids: Vec<String>,
        all_matching: bool,
        q: Option<String>,
    ) -> Result<usize, ApiError> {
        self.run_db(move |c| {
            let targets: Vec<String> = if all_matching {
                let mut stmt = c.prepare("SELECT uuid FROM users").map_err(db_err)?;
                let ql = q.map(|s| s.to_ascii_lowercase());
                let matched: Vec<String> = stmt
                    .query_map([], |r| r.get::<_, String>(0))
                    .map_err(db_err)?
                    .filter_map(Result::ok)
                    .filter(|u| ql.as_ref().map(|pat| u.to_ascii_lowercase().contains(pat)).unwrap_or(true))
                    .collect();
                matched
            } else {
                uuids
            };
            let mut deleted = 0usize;
            for u in targets {
                deleted += c.execute("DELETE FROM users WHERE uuid = ?1", params![u]).map_err(db_err)?;
                let _ = c.execute("DELETE FROM config_sessions WHERE uuid = ?1", params![u]);
                let _ = c.execute("DELETE FROM config_profiles WHERE uuid = ?1", params![u]);
            }
            Ok(deleted)
        })
        .await
    }

    // ------------------------------------------------------------------------
    // Saved Config Profiles (/api/v1/profiles)
    // ------------------------------------------------------------------------

    pub async fn list_profiles(&self, owner: &str) -> Result<Vec<ConfigProfileItem>, ApiError> {
        let o = owner.to_string();
        self.run_db(move |c| {
            let mut stmt = c
                .prepare("SELECT id, uuid, label, alias, needs_relink, last_opened_at, created_at, updated_at FROM config_profiles WHERE owner = ?1 ORDER BY updated_at DESC")
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![o], |r| {
                    Ok(ConfigProfileItem {
                        id: r.get(0)?,
                        uuid: r.get(1)?,
                        label: r.get(2)?,
                        alias: r.get(3)?,
                        needs_relink: r.get::<_, i64>(4)? != 0,
                        last_opened_at: r.get(5)?,
                        created_at: r.get(6)?,
                        updated_at: r.get(7)?,
                    })
                })
                .map_err(db_err)?;
            let mut out = Vec::new();
            for item in rows {
                out.push(item.map_err(db_err)?);
            }
            Ok(out)
        })
        .await
    }

    pub async fn save_profile(
        &self,
        owner: &str,
        uuid: &str,
        encrypted_password: &str,
        label: &str,
    ) -> Result<ConfigProfileItem, ApiError> {
        let existing = self.list_profiles(owner).await?;
        let already = existing.iter().find(|p| p.uuid == uuid);
        if already.is_none() && existing.len() >= MAX_PROFILES_PER_OWNER {
            return Err(ApiError::with_message(
                ErrorCode::Forbidden,
                format!("You can save at most {MAX_PROFILES_PER_OWNER} configurations"),
            ));
        }
        if existing.iter().any(|p| p.label == label && p.uuid != uuid) {
            return Err(ApiError::with_message(
                ErrorCode::UserAlreadyExists,
                format!("You already have a saved configuration named \"{label}\""),
            ));
        }
        let now = Utc::now().timestamp_millis();
        let o = owner.to_string();
        let u = uuid.to_string();
        let ep = encrypted_password.to_string();
        let lbl = label.to_string();

        if let Some(prev) = already.cloned() {
            self.run_db(move |c| {
                c.execute(
                    "UPDATE config_profiles SET encrypted_password = ?1, label = ?2, needs_relink = 0, updated_at = ?3 WHERE id = ?4 AND owner = ?5",
                    params![ep, lbl, now, prev.id, o],
                )
                .map_err(db_err)?;
                Ok(ConfigProfileItem {
                    label: lbl,
                    needs_relink: false,
                    updated_at: now,
                    ..prev
                })
            })
            .await
        } else {
            let id = generate_uuid();
            self.run_db(move |c| {
                c.execute(
                    "INSERT INTO config_profiles (id, owner, uuid, encrypted_password, label, alias, needs_relink, created_at, updated_at) VALUES (?1,?2,?3,?4,?5,NULL,0,?6,?6)",
                    params![id, o, u, ep, lbl, now],
                )
                .map_err(db_err)?;
                Ok(ConfigProfileItem {
                    id,
                    uuid: u,
                    label: lbl,
                    alias: None,
                    needs_relink: false,
                    last_opened_at: None,
                    created_at: now,
                    updated_at: now,
                })
            })
            .await
        }
    }

    pub async fn update_profile(
        &self,
        owner: &str,
        id: &str,
        label: Option<String>,
        alias: Option<Option<String>>,
    ) -> Result<Option<ConfigProfileItem>, ApiError> {
        let o = owner.to_string();
        let pid = id.to_string();
        let now = Utc::now().timestamp_millis();
        self.run_db(move |c| {
            let current = c
                .query_row(
                    "SELECT id, uuid, label, alias, needs_relink, last_opened_at, created_at, updated_at FROM config_profiles WHERE owner = ?1 AND id = ?2",
                    params![o, pid],
                    |r| {
                        Ok(ConfigProfileItem {
                            id: r.get(0)?,
                            uuid: r.get(1)?,
                            label: r.get(2)?,
                            alias: r.get(3)?,
                            needs_relink: r.get::<_, i64>(4)? != 0,
                            last_opened_at: r.get(5)?,
                            created_at: r.get(6)?,
                            updated_at: r.get(7)?,
                        })
                    },
                )
                .optional()
                .map_err(db_err)?;
            let Some(mut cur) = current else {
                return Ok(None);
            };
            if let Some(lbl) = label {
                let clash: i64 = c
                    .query_row(
                        "SELECT COUNT(*) FROM config_profiles WHERE owner = ?1 AND label = ?2 AND id != ?3",
                        params![o, lbl, pid],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                if clash > 0 {
                    return Err(ApiError::with_message(
                        ErrorCode::UserAlreadyExists,
                        format!("You already have a saved configuration named \"{lbl}\""),
                    ));
                }
                cur.label = lbl;
            }
            if let Some(al_opt) = alias {
                if let Some(ref al) = al_opt {
                    let clash: i64 = c
                        .query_row(
                            "SELECT COUNT(*) FROM config_profiles WHERE alias = ?1 AND id != ?2",
                            params![al, pid],
                            |r| r.get(0),
                        )
                        .unwrap_or(0);
                    if clash > 0 {
                        return Err(ApiError::with_message(
                            ErrorCode::UserAlreadyExists,
                            format!("\"{al}\" is already taken"),
                        ));
                    }
                }
                cur.alias = al_opt;
            }
            cur.updated_at = now;
            c.execute(
                "UPDATE config_profiles SET label = ?1, alias = ?2, updated_at = ?3 WHERE owner = ?4 AND id = ?5",
                params![cur.label, cur.alias, cur.updated_at, o, pid],
            )
            .map_err(db_err)?;
            Ok(Some(cur))
        })
        .await
    }

    pub async fn delete_profile(&self, owner: &str, id: &str) -> Result<bool, ApiError> {
        let o = owner.to_string();
        let pid = id.to_string();
        self.run_db(move |c| {
            let n = c
                .execute("DELETE FROM config_profiles WHERE owner = ?1 AND id = ?2", params![o, pid])
                .map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    pub async fn open_profile_secret(&self, owner: &str, id: &str) -> Result<Option<(String, String)>, ApiError> {
        let o = owner.to_string();
        let pid = id.to_string();
        let now = Utc::now().timestamp_millis();
        self.run_db(move |c| {
            let row = c
                .query_row(
                    "SELECT uuid, encrypted_password FROM config_profiles WHERE owner = ?1 AND id = ?2",
                    params![o, pid],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()
                .map_err(db_err)?;
            if row.is_some() {
                let _ = c.execute(
                    "UPDATE config_profiles SET last_opened_at = ?1 WHERE owner = ?2 AND id = ?3",
                    params![now, o, pid],
                );
            }
            Ok(row)
        })
        .await
    }

    pub async fn mark_profile_broken(&self, owner: &str, id: &str) {
        let o = owner.to_string();
        let pid = id.to_string();
        let _ = self
            .run_db(move |c| {
                c.execute(
                    "UPDATE config_profiles SET needs_relink = 1 WHERE owner = ?1 AND id = ?2",
                    params![o, pid],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await;
    }

    // ------------------------------------------------------------------------
    // Linked Accounts (/api/v1/linked-accounts)
    // ------------------------------------------------------------------------

    pub async fn list_linked_accounts(&self, user_uuid: &str) -> Result<Vec<Value>, ApiError> {
        let u = user_uuid.to_string();
        self.run_db(move |c| {
            let mut stmt = c
                .prepare("SELECT id, platform, label, identity, config_json, manifest_urls_json, auto_push, last_pushed_at, last_status, created_at, updated_at FROM linked_accounts WHERE user_uuid = ?1 ORDER BY created_at DESC")
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![u], |r| {
                    let cfg_str: String = r.get(4)?;
                    let urls_str: String = r.get(5)?;
                    Ok(json!({
                        "id": r.get::<_, String>(0)?,
                        "platform": r.get::<_, String>(1)?,
                        "label": r.get::<_, String>(2)?,
                        "identity": r.get::<_, Option<String>>(3)?,
                        "config": serde_json::from_str::<Value>(&cfg_str).unwrap_or_else(|_| json!({})),
                        "manifestUrls": serde_json::from_str::<Value>(&urls_str).unwrap_or_else(|_| json!([])),
                        "autoPush": r.get::<_, i64>(6)? != 0,
                        "lastPushedAt": r.get::<_, Option<i64>>(7)?,
                        "lastStatus": r.get::<_, Option<String>>(8)?,
                        "createdAt": r.get::<_, i64>(9)?,
                        "updatedAt": r.get::<_, i64>(10)?,
                    }))
                })
                .map_err(db_err)?;
            let mut out = Vec::new();
            for item in rows {
                out.push(item.map_err(db_err)?);
            }
            Ok(out)
        })
        .await
    }

    pub async fn create_linked_account(
        &self,
        user_uuid: &str,
        platform: &str,
        label: &str,
        identity: Option<String>,
        input_json: Value,
        manifest_urls: Vec<String>,
    ) -> Result<Value, ApiError> {
        let id = generate_uuid();
        let now = Utc::now().timestamp_millis();
        let cfg = json!({ "instanceUrl": input_json.get("instanceUrl") });
        let cred_enc = encrypt_string(&input_json.to_string(), Some(&GLOBAL_CONFIG.secret_key))?;
        let u = user_uuid.to_string();
        let pl = platform.to_string();
        let lbl = label.to_string();
        let cfg_str = cfg.to_string();
        let urls_str = serde_json::to_string(&manifest_urls).unwrap_or_else(|_| "[]".to_string());

        self.run_db(move |c| {
            c.execute(
                "INSERT INTO linked_accounts (id, user_uuid, platform, label, identity, config_json, credentials_enc, manifest_urls_json, auto_push, created_at, updated_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,0,?9,?9)",
                params![id, u, pl, lbl, identity, cfg_str, cred_enc, urls_str, now],
            )
            .map_err(db_err)?;
            Ok(json!({
                "id": id,
                "platform": pl,
                "label": lbl,
                "identity": identity,
                "config": cfg,
                "manifestUrls": manifest_urls,
                "autoPush": false,
                "lastPushedAt": Value::Null,
                "lastStatus": Value::Null,
                "createdAt": now,
                "updatedAt": now,
            }))
        })
        .await
    }

    pub async fn update_linked_account(
        &self,
        user_uuid: &str,
        id: &str,
        label: Option<String>,
        auto_push: Option<bool>,
        manifest_urls: Option<Vec<String>>,
    ) -> Result<Option<Value>, ApiError> {
        let u = user_uuid.to_string();
        let lid = id.to_string();
        let now = Utc::now().timestamp_millis();
        self.run_db(move |c| {
            let exists: Option<(String, i64, String)> = c
                .query_row(
                    "SELECT label, auto_push, manifest_urls_json FROM linked_accounts WHERE user_uuid = ?1 AND id = ?2",
                    params![u, lid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(db_err)?;
            let Some((cur_lbl, cur_ap, cur_urls)) = exists else {
                return Ok(None);
            };
            let new_lbl = label.unwrap_or(cur_lbl);
            let new_ap = auto_push.map(|b| if b { 1 } else { 0 }).unwrap_or(cur_ap);
            let new_urls = manifest_urls
                .map(|v| serde_json::to_string(&v).unwrap_or_else(|_| "[]".to_string()))
                .unwrap_or(cur_urls);
            c.execute(
                "UPDATE linked_accounts SET label = ?1, auto_push = ?2, manifest_urls_json = ?3, updated_at = ?4 WHERE user_uuid = ?5 AND id = ?6",
                params![new_lbl, new_ap, new_urls, now, u, lid],
            )
            .map_err(db_err)?;
            Ok(Some(json!({ "id": lid, "label": new_lbl, "autoPush": new_ap != 0 })))
        })
        .await?;
        let all = self.list_linked_accounts(user_uuid).await?;
        Ok(all.into_iter().find(|v| v.get("id").and_then(|x| x.as_str()) == Some(id)))
    }

    pub async fn delete_linked_account(&self, user_uuid: &str, id: &str) -> Result<bool, ApiError> {
        let u = user_uuid.to_string();
        let lid = id.to_string();
        self.run_db(move |c| {
            let n = c
                .execute("DELETE FROM linked_accounts WHERE user_uuid = ?1 AND id = ?2", params![u, lid])
                .map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    pub async fn get_linked_account_secret(&self, user_uuid: &str, id: &str) -> Result<Option<(String, Value, Vec<String>)>, ApiError> {
        let u = user_uuid.to_string();
        let lid = id.to_string();
        self.run_db(move |c| {
            let row: Option<(String, String, String)> = c
                .query_row(
                    "SELECT platform, credentials_enc, manifest_urls_json FROM linked_accounts WHERE user_uuid = ?1 AND id = ?2",
                    params![u, lid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(db_err)?;
            let Some((platform, enc, urls_json)) = row else {
                return Ok(None);
            };
            let dec = decrypt_string(&enc, Some(&GLOBAL_CONFIG.secret_key))?;
            let creds: Value = serde_json::from_str(&dec).unwrap_or_else(|_| json!({}));
            let urls: Vec<String> = serde_json::from_str(&urls_json).unwrap_or_default();
            Ok(Some((platform, creds, urls)))
        })
        .await
    }

    pub async fn mark_linked_account_pushed(&self, id: &str, status: &str) {
        let lid = id.to_string();
        let st = status.to_string();
        let now = Utc::now().timestamp_millis();
        let _ = self
            .run_db(move |c| {
                c.execute(
                    "UPDATE linked_accounts SET last_pushed_at = ?1, last_status = ?2, updated_at = ?1 WHERE id = ?3",
                    params![now, st, lid],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await;
    }

    // ------------------------------------------------------------------------
    // App Reports (/api/v1/reports & /api/v1/dashboard/reports)
    // ------------------------------------------------------------------------

    pub async fn create_app_report(
        &self,
        platform: &str,
        app_version: Option<String>,
        summary: &str,
        details: Value,
        origin: Option<String>,
    ) -> Result<String, ApiError> {
        let code = format!(
            "{}-{}",
            generate_uuid()[..4].to_ascii_uppercase(),
            generate_uuid()[4..8].to_ascii_uppercase()
        );
        let now = Utc::now().timestamp_millis();
        let pl = platform.to_string();
        let sm = summary.to_string();
        let det = details.to_string();
        let c_ret = code.clone();
        self.run_db(move |c| {
            c.execute(
                "INSERT INTO app_reports (code, platform, app_version, summary, details_json, origin, created_at) VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![c_ret, pl, app_version, sm, det, origin, now],
            )
            .map_err(db_err)?;
            Ok(c_ret)
        })
        .await
    }

    pub async fn list_app_reports(&self, page: usize, page_size: usize) -> Result<(Vec<Value>, usize), ApiError> {
        let offset = (page.max(1) - 1) * page_size;
        let ps = page_size;
        self.run_db(move |c| {
            let total: i64 = c.query_row("SELECT COUNT(*) FROM app_reports", [], |r| r.get(0)).unwrap_or(0);
            let mut stmt = c
                .prepare("SELECT code, platform, app_version, summary, origin, created_at FROM app_reports ORDER BY created_at DESC LIMIT ?1 OFFSET ?2")
                .map_err(db_err)?;
            let items: Vec<Value> = stmt
                .query_map(params![ps as i64, offset as i64], |r| {
                    Ok(json!({
                        "code": r.get::<_, String>(0)?,
                        "platform": r.get::<_, String>(1)?,
                        "appVersion": r.get::<_, Option<String>>(2)?,
                        "summary": r.get::<_, String>(3)?,
                        "origin": r.get::<_, Option<String>>(4)?,
                        "createdAt": r.get::<_, i64>(5)?,
                    }))
                })
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();
            Ok((items, total.max(0) as usize))
        })
        .await
    }

    pub async fn get_app_report(&self, code: &str) -> Result<Option<Value>, ApiError> {
        let cd = code.trim().to_ascii_uppercase();
        self.run_db(move |c| {
            c.query_row(
                "SELECT code, platform, app_version, summary, details_json, origin, created_at FROM app_reports WHERE code = ?1",
                params![cd],
                |r| {
                    let det: String = r.get(4)?;
                    Ok(json!({
                        "code": r.get::<_, String>(0)?,
                        "platform": r.get::<_, String>(1)?,
                        "appVersion": r.get::<_, Option<String>>(2)?,
                        "summary": r.get::<_, String>(3)?,
                        "details": serde_json::from_str::<Value>(&det).unwrap_or_else(|_| json!({})),
                        "origin": r.get::<_, Option<String>>(5)?,
                        "createdAt": r.get::<_, i64>(6)?,
                    }))
                },
            )
            .optional()
            .map_err(db_err)
        })
        .await
    }

    pub async fn delete_app_reports(&self, all: bool, codes: Vec<String>) -> Result<usize, ApiError> {
        self.run_db(move |c| {
            if all {
                c.execute("DELETE FROM app_reports", []).map_err(db_err)
            } else {
                let mut total = 0;
                for code in codes {
                    total += c
                        .execute("DELETE FROM app_reports WHERE code = ?1", params![code.trim().to_ascii_uppercase()])
                        .map_err(db_err)?;
                }
                Ok(total)
            }
        })
        .await
    }

    // ------------------------------------------------------------------------
    // Cache Inspection & Maintenance
    // ------------------------------------------------------------------------

    pub async fn cache_stats(&self) -> Result<(usize, usize, usize), ApiError> {
        let now = Utc::now().timestamp();
        self.run_db(move |c| {
            let items: i64 = c.query_row("SELECT COUNT(*) FROM cache_entries", [], |r| r.get(0)).unwrap_or(0);
            let expired: i64 = c
                .query_row("SELECT COUNT(*) FROM cache_entries WHERE expires_at <= ?1", params![now], |r| r.get(0))
                .unwrap_or(0);
            let est_bytes: i64 = c
                .query_row("SELECT COALESCE(SUM(LENGTH(cache_key) + LENGTH(value_json)), 0) FROM cache_entries", [], |r| r.get(0))
                .unwrap_or(0);
            Ok((items.max(0) as usize, expired.max(0) as usize, est_bytes.max(0) as usize))
        })
        .await
    }

    pub async fn scan_sql_cache_prefix(&self, prefix: &str) -> Result<usize, ApiError> {
        let like = format!("{prefix}%");
        self.run_db(move |c| {
            let n: i64 = c
                .query_row("SELECT COUNT(*) FROM cache_entries WHERE cache_key LIKE ?1", params![like], |r| r.get(0))
                .unwrap_or(0);
            Ok(n.max(0) as usize)
        })
        .await
    }

    pub async fn clear_sql_cache(&self, prefix: Option<String>) -> Result<usize, ApiError> {
        self.run_db(move |c| match prefix {
            Some(p) => c.execute("DELETE FROM cache_entries WHERE cache_key LIKE ?1", params![format!("{p}%")]).map_err(db_err),
            None => c.execute("DELETE FROM cache_entries", []).map_err(db_err),
        })
        .await
    }

    pub async fn clear_expired_sql_cache(&self) -> Result<usize, ApiError> {
        let now = Utc::now().timestamp();
        self.run_db(move |c| {
            c.execute("DELETE FROM cache_entries WHERE expires_at <= ?1", params![now]).map_err(db_err)
        })
        .await
    }

    pub async fn prune_expired_config_sessions(&self) -> Result<usize, ApiError> {
        let now = Utc::now().timestamp_millis();
        self.run_db(move |c| {
            c.execute("DELETE FROM config_sessions WHERE expires_at <= ?1", params![now]).map_err(db_err)
        })
        .await
    }

    pub async fn optimize_sqlite(&self) -> Result<(), ApiError> {
        self.run_db(|c| {
            c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA optimize;").map_err(db_err)
        })
        .await
    }

    // ------------------------------------------------------------------------
    // Generic Dashboard State Store (arr, usenet providers, settings, blocklist)
    // ------------------------------------------------------------------------

    pub async fn get_kv_json(&self, namespace: &str, item_key: &str) -> Result<Option<Value>, ApiError> {
        let ns = namespace.to_string();
        let ik = item_key.to_string();
        self.run_db(move |c| {
            let raw: Option<String> = c
                .query_row(
                    "SELECT value_json FROM kv_dashboard_state WHERE namespace = ?1 AND item_key = ?2",
                    params![ns, ik],
                    |r| r.get(0),
                )
                .optional()
                .map_err(db_err)?;
            Ok(raw.and_then(|s| serde_json::from_str(&s).ok()))
        })
        .await
    }

    pub async fn set_kv_json(&self, namespace: &str, item_key: &str, value: Value) -> Result<(), ApiError> {
        let ns = namespace.to_string();
        let ik = item_key.to_string();
        let raw = value.to_string();
        let now = Utc::now().timestamp_millis();
        self.run_db(move |c| {
            c.execute(
                "INSERT OR REPLACE INTO kv_dashboard_state (namespace, item_key, value_json, updated_at) VALUES (?1,?2,?3,?4)",
                params![ns, ik, raw, now],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    // ------------------------------------------------------------------------
    // Runtime Settings (/api/v1/dashboard/settings)
    // ------------------------------------------------------------------------

    pub async fn load_runtime_settings_map(&self) -> Result<HashMap<String, Value>, ApiError> {
        self.run_db(|c| {
            let mut stmt = c
                .prepare("SELECT key, value_json FROM runtime_settings")
                .map_err(db_err)?;
            let mut map = HashMap::new();
            let rows = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                .map_err(db_err)?;
            for item in rows {
                let (k, vj) = item.map_err(db_err)?;
                if let Ok(v) = serde_json::from_str::<Value>(&vj) {
                    map.insert(k, v);
                }
            }
            Ok(map)
        })
        .await
    }

    pub async fn set_runtime_setting(&self, key: &str, value: Value, updated_by: &str) -> Result<(), ApiError> {
        let k = key.to_string();
        let vj = value.to_string();
        let by = updated_by.to_string();
        let now = Utc::now().timestamp_millis();
        SETTINGS_VERSION.fetch_add(1, Ordering::Relaxed);
        self.run_db(move |c| {
            c.execute(
                "INSERT OR REPLACE INTO runtime_settings (key, value_json, updated_by, updated_at) VALUES (?1,?2,?3,?4)",
                params![k, vj, by, now],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn delete_runtime_setting(&self, key: &str) -> Result<bool, ApiError> {
        let k = key.to_string();
        SETTINGS_VERSION.fetch_add(1, Ordering::Relaxed);
        self.run_db(move |c| {
            let n = c
                .execute("DELETE FROM runtime_settings WHERE key = ?1", params![k])
                .map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    pub fn settings_version(&self) -> u64 {
        SETTINGS_VERSION.load(Ordering::Relaxed)
    }

    // ------------------------------------------------------------------------
    // Blocklist Repository (/api/v1/dashboard/blocklist & /blocklist)
    // ------------------------------------------------------------------------

    pub async fn blocklist_snapshot_raw(&self) -> Result<(Vec<Value>, Vec<Value>, usize, usize), ApiError> {
        self.run_db(|c| {
            let total_entries: i64 = c.query_row("SELECT COUNT(*) FROM blocklist_entries", [], |r| r.get(0)).unwrap_or(0);
            let total_overrides: i64 = c.query_row("SELECT COUNT(*) FROM blocklist_overrides", [], |r| r.get(0)).unwrap_or(0);

            let mut s_stmt = c
                .prepare("SELECT id, kind, name, url, enabled, trust, refresh_seconds, last_checked, last_updated, status FROM blocklist_sources ORDER BY name ASC")
                .map_err(db_err)?;
            let sources: Vec<Value> = s_stmt
                .query_map([], |r| {
                    let sid: String = r.get(0)?;
                    let cnt: i64 = c
                        .query_row("SELECT COUNT(*) FROM blocklist_entries WHERE source_id = ?1", params![sid], |x| x.get(0))
                        .unwrap_or(0);
                    Ok(json!({
                        "id": sid,
                        "kind": r.get::<_, String>(1)?,
                        "name": r.get::<_, String>(2)?,
                        "url": r.get::<_, Option<String>>(3)?,
                        "enabled": r.get::<_, i64>(4)? != 0,
                        "trust": r.get::<_, String>(5)?,
                        "refreshSeconds": r.get::<_, i64>(6)?,
                        "lastChecked": to_unix_sec(r.get::<_, i64>(7)?),
                        "lastUpdated": to_unix_sec(r.get::<_, i64>(8)?),
                        "status": r.get::<_, Option<String>>(9)?,
                        "count": cnt,
                        "uniqueCount": cnt,
                    }))
                })
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();

            let mut t_stmt = c
                .prepare("SELECT id, provider, name, enabled, interval_seconds, last_pushed, last_checked, status, error, artifacts_json FROM blocklist_targets ORDER BY name ASC")
                .map_err(db_err)?;
            let targets: Vec<Value> = t_stmt
                .query_map([], |r| {
                    let art: String = r.get(9)?;
                    Ok(json!({
                        "id": r.get::<_, String>(0)?,
                        "provider": r.get::<_, String>(1)?,
                        "providerLabel": r.get::<_, String>(1)?,
                        "name": r.get::<_, String>(2)?,
                        "enabled": r.get::<_, i64>(3)? != 0,
                        "intervalSeconds": r.get::<_, i64>(4)?,
                        "lastPushed": to_unix_sec(r.get::<_, i64>(5)?),
                        "lastChecked": to_unix_sec(r.get::<_, i64>(6)?),
                        "status": r.get::<_, Option<String>>(7)?,
                        "error": r.get::<_, Option<String>>(8)?,
                        "hasCredential": true,
                        "summary": Value::Null,
                        "artifacts": serde_json::from_str::<Value>(&art).unwrap_or_else(|_| json!([])),
                    }))
                })
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();

            Ok((sources, targets, total_entries.max(0) as usize, total_overrides.max(0) as usize))
        })
        .await
    }

    pub async fn blocklist_list_entries(
        &self,
        q: Option<String>,
        source_id: Option<String>,
        verdict: Option<String>,
        kind: Option<String>,
        page: usize,
        page_size: usize,
    ) -> Result<Value, ApiError> {
        let lim = page_size.clamp(1, 100);
        let pg = page.max(1);
        let offset = (pg - 1) * lim;
        self.run_db(move |c| {
            let source_meta: HashMap<String, (String, String)> = c
                .prepare("SELECT id, name, trust FROM blocklist_sources")
                .map_err(db_err)?
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        (r.get::<_, String>(1)?, r.get::<_, String>(2)?),
                    ))
                })
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();

            let mut stmt = c
                .prepare("SELECT source_id, release_key, kind, verdict, reason, updated_at FROM blocklist_entries ORDER BY updated_at DESC LIMIT 5000")
                .map_err(db_err)?;
            let ov_set: HashSet<String> = c
                .prepare("SELECT release_key FROM blocklist_overrides")
                .map_err(db_err)?
                .query_map([], |r| r.get::<_, String>(0))
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();

            let ql = q
                .as_ref()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty());

            struct AggRow {
                key: String,
                kind: String,
                verdict: String,
                last_at: i64,
                sources: Vec<Value>,
            }
            let mut order: Vec<String> = Vec::new();
            let mut grouped: HashMap<String, AggRow> = HashMap::new();

            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, i64>(5)?,
                    ))
                })
                .map_err(db_err)?;
            for item in rows {
                let (sid, rkey, kd, vd, rsn, ts_raw) = item.map_err(db_err)?;
                let ts_sec = if ts_raw > 1_000_000_000_000 {
                    ts_raw / 1000
                } else {
                    ts_raw
                };
                if source_id
                    .as_deref()
                    .map(|s| !s.is_empty() && s != sid)
                    .unwrap_or(false)
                {
                    continue;
                }
                if verdict
                    .as_deref()
                    .map(|v| !v.is_empty() && v != vd)
                    .unwrap_or(false)
                {
                    continue;
                }
                if kind
                    .as_deref()
                    .map(|k| !k.is_empty() && k != kd)
                    .unwrap_or(false)
                {
                    continue;
                }
                if let Some(ref pat) = ql {
                    if !rkey.to_ascii_lowercase().contains(pat)
                        && !rsn.as_deref().unwrap_or("").to_ascii_lowercase().contains(pat)
                    {
                        continue;
                    }
                }
                let (sname, strust) = source_meta
                    .get(&sid)
                    .cloned()
                    .unwrap_or_else(|| (sid.clone(), "corroborate".to_string()));
                let src_val = json!({
                    "id": sid,
                    "name": sname,
                    "trust": strust,
                    "verdict": vd,
                    "n": 1,
                    "lastAt": ts_sec,
                    "backbones": [],
                });
                if let Some(existing) = grouped.get_mut(&rkey) {
                    existing.last_at = existing.last_at.max(ts_sec);
                    existing.sources.push(src_val);
                } else {
                    order.push(rkey.clone());
                    grouped.insert(
                        rkey.clone(),
                        AggRow {
                            key: rkey,
                            kind: kd,
                            verdict: vd,
                            last_at: ts_sec,
                            sources: vec![src_val],
                        },
                    );
                }
            }
            let total = order.len();
            let entries: Vec<Value> = order
                .into_iter()
                .skip(offset)
                .take(lim)
                .filter_map(|k| grouped.remove(&k))
                .map(|agg| {
                    json!({
                        "key": agg.key,
                        "kind": agg.kind,
                        "verdict": agg.verdict,
                        "lastAt": agg.last_at,
                        "overridden": ov_set.contains(&agg.key),
                        "backbones": [],
                        "sources": agg.sources,
                    })
                })
                .collect();
            Ok(json!({ "entries": entries, "total": total, "page": pg, "pageSize": lim }))
        })
        .await
    }

    pub async fn blocklist_mark(
        &self,
        key: &str,
        kind: &str,
        verdict: &str,
        reason: Option<String>,
    ) -> Result<(), ApiError> {
        let now = Utc::now().timestamp_millis();
        let k = key.to_string();
        let kd = kind.to_string();
        let vd = verdict.to_string();
        self.run_db(move |c| {
            c.execute(
                "INSERT OR IGNORE INTO blocklist_sources (id, kind, name, enabled, trust, last_checked, last_updated) VALUES ('local','local','Local Verdicts',1,'full',?1,?1)",
                params![now],
            )
            .map_err(db_err)?;
            c.execute(
                "INSERT OR REPLACE INTO blocklist_entries (source_id, release_key, kind, verdict, reason, updated_at) VALUES ('local',?1,?2,?3,?4,?5)",
                params![k, kd, vd, reason, now],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn blocklist_unmark(&self, key: &str, reason: Option<String>) -> Result<(), ApiError> {
        let now = Utc::now().timestamp_millis();
        let k = key.to_string();
        self.run_db(move |c| {
            c.execute(
                "INSERT OR REPLACE INTO blocklist_overrides (release_key, kind, action, reason, created_at) VALUES (?1,'torrent','allow',?2,?3)",
                params![k, reason, now],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn blocklist_delete_entries(&self, keys: Vec<String>) -> Result<usize, ApiError> {
        self.run_db(move |c| {
            let mut n = 0;
            for k in keys {
                n += c.execute("DELETE FROM blocklist_entries WHERE release_key = ?1", params![k]).map_err(db_err)?;
            }
            Ok(n)
        })
        .await
    }

    pub async fn blocklist_list_overrides(&self) -> Result<Vec<Value>, ApiError> {
        self.run_db(|c| {
            let mut stmt = c
                .prepare("SELECT release_key, kind, action, reason, created_at FROM blocklist_overrides ORDER BY created_at DESC")
                .map_err(db_err)?;
            let rows: Vec<Value> = stmt
                .query_map([], |r| {
                    Ok(json!({
                        "key": r.get::<_, String>(0)?,
                        "kind": r.get::<_, String>(1)?,
                        "action": r.get::<_, String>(2)?,
                        "reason": r.get::<_, Option<String>>(3)?,
                        "createdAt": r.get::<_, i64>(4)?,
                    }))
                })
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();
            Ok(rows)
        })
        .await
    }

    pub async fn blocklist_delete_override(&self, key: &str) -> Result<usize, ApiError> {
        let k = key.to_string();
        self.run_db(move |c| {
            c.execute("DELETE FROM blocklist_overrides WHERE release_key = ?1", params![k]).map_err(db_err)
        })
        .await
    }

    pub async fn blocklist_clear_all_overrides(&self) -> Result<usize, ApiError> {
        self.run_db(|c| {
            c.execute("DELETE FROM blocklist_overrides", []).map_err(db_err)
        })
        .await
    }

    pub async fn blocklist_add_remote_source(&self, name: &str, url: &str, trust: &str, refresh_seconds: i64) -> Result<String, ApiError> {
        let id = generate_uuid();
        let now = Utc::now().timestamp_millis();
        let nm = name.to_string();
        let ur = url.to_string();
        let tr = trust.to_string();
        let ret = id.clone();
        self.run_db(move |c| {
            c.execute(
                "INSERT INTO blocklist_sources (id, kind, name, url, enabled, trust, refresh_seconds, last_checked, last_updated, status)
                 VALUES (?1,'remote',?2,?3,1,?4,?5,?6,0,'pending')",
                params![id, nm, ur, tr, refresh_seconds, now],
            )
            .map_err(db_err)?;
            Ok(ret)
        })
        .await
    }

    pub async fn blocklist_remove_source(&self, id: &str) -> Result<usize, ApiError> {
        let sid = id.to_string();
        self.run_db(move |c| {
            let _ = c.execute("DELETE FROM blocklist_entries WHERE source_id = ?1", params![sid]);
            c.execute("DELETE FROM blocklist_sources WHERE id = ?1", params![sid]).map_err(db_err)
        })
        .await
    }

    pub async fn blocklist_update_source(&self, id: &str, enabled: Option<bool>, trust: Option<String>, name: Option<String>) -> Result<(), ApiError> {
        let sid = id.to_string();
        self.run_db(move |c| {
            if let Some(en) = enabled {
                c.execute("UPDATE blocklist_sources SET enabled = ?1 WHERE id = ?2", params![if en { 1 } else { 0 }, sid]).map_err(db_err)?;
            }
            if let Some(tr) = trust {
                c.execute("UPDATE blocklist_sources SET trust = ?1 WHERE id = ?2", params![tr, sid]).map_err(db_err)?;
            }
            if let Some(nm) = name {
                c.execute("UPDATE blocklist_sources SET name = ?1 WHERE id = ?2", params![nm, sid]).map_err(db_err)?;
            }
            Ok(())
        })
        .await
    }

    pub async fn blocklist_list_sources_urls(&self) -> Result<Vec<(String, String)>, ApiError> {
        self.run_db(|c| {
            let mut stmt = c
                .prepare("SELECT id, url FROM blocklist_sources WHERE enabled = 1 AND url IS NOT NULL")
                .map_err(db_err)?;
            let out = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();
            Ok(out)
        })
        .await
    }

    pub async fn blocklist_replace_source_entries(
        &self,
        source_id: &str,
        entries: Vec<(String, String, String, Option<String>)>,
        status: &str,
    ) -> Result<(), ApiError> {
        let sid = source_id.to_string();
        let st = status.to_string();
        let now = Utc::now().timestamp_millis();
        self.run_db(move |c| {
            c.execute("DELETE FROM blocklist_entries WHERE source_id = ?1", params![sid]).map_err(db_err)?;
            for (rkey, kd, vd, rsn) in entries {
                c.execute(
                    "INSERT OR REPLACE INTO blocklist_entries (source_id, release_key, kind, verdict, reason, updated_at) VALUES (?1,?2,?3,?4,?5,?6)",
                    params![sid, rkey, kd, vd, rsn, now],
                )
                .map_err(db_err)?;
            }
            c.execute(
                "UPDATE blocklist_sources SET last_checked = ?1, last_updated = ?1, status = ?2 WHERE id = ?3",
                params![now, st, sid],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    pub async fn blocklist_export_ndjson(&self, scope: &str, format: &str) -> Result<String, ApiError> {
        let local_only = scope != "all";
        let warden = format == "warden";
        self.run_db(move |c| {
            let sql = if local_only {
                "SELECT release_key, kind, verdict, reason, updated_at FROM blocklist_entries WHERE source_id = 'local' ORDER BY updated_at DESC"
            } else {
                "SELECT release_key, kind, verdict, reason, updated_at FROM blocklist_entries ORDER BY updated_at DESC"
            };
            let mut stmt = c.prepare(sql).map_err(db_err)?;
            let mut lines = Vec::new();
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<String>>(3)?,
                        r.get::<_, i64>(4)?,
                    ))
                })
                .map_err(db_err)?;
            for row in rows {
                let (key, kind, verdict, reason, ts) = row.map_err(db_err)?;
                let obj = if warden {
                    json!({ "key": key, "verdict": verdict, "updatedAt": ts })
                } else {
                    json!({ "key": key, "kind": kind, "verdict": verdict, "reason": reason, "updatedAt": ts })
                };
                lines.push(obj.to_string());
            }
            Ok(lines.join("\n"))
        })
        .await
    }

    pub async fn blocklist_upsert_target(
        &self,
        id: Option<String>,
        provider: &str,
        name: &str,
        enabled: bool,
        interval_seconds: i64,
        config_json: Value,
    ) -> Result<String, ApiError> {
        let tid = id.unwrap_or_else(generate_uuid);
        let enc = encrypt_string(&config_json.to_string(), Some(&GLOBAL_CONFIG.secret_key))?;
        let pr = provider.to_string();
        let nm = name.to_string();
        let ret = tid.clone();
        self.run_db(move |c| {
            c.execute(
                "INSERT OR REPLACE INTO blocklist_targets (id, provider, name, enabled, interval_seconds, last_pushed, last_checked, status, error, config_enc, artifacts_json)
                 VALUES (?1,?2,?3,?4,?5,0,0,'pending',NULL,?6,'[]')",
                params![tid, pr, nm, if enabled { 1 } else { 0 }, interval_seconds, enc],
            )
            .map_err(db_err)?;
            Ok(ret)
        })
        .await
    }

    pub async fn blocklist_delete_target(&self, id: &str) -> Result<bool, ApiError> {
        let tid = id.to_string();
        self.run_db(move |c| {
            let n = c
                .execute("DELETE FROM blocklist_targets WHERE id = ?1", params![tid])
                .map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    pub async fn blocklist_get_target_config(&self, id: &str) -> Result<Option<(String, Value)>, ApiError> {
        let tid = id.to_string();
        self.run_db(move |c| {
            let row: Option<(String, String)> = c
                .query_row(
                    "SELECT provider, config_enc FROM blocklist_targets WHERE id = ?1",
                    params![tid],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(db_err)?;
            let Some((provider, enc)) = row else {
                return Ok(None);
            };
            let dec = decrypt_string(&enc, Some(&GLOBAL_CONFIG.secret_key))?;
            let cfg: Value = serde_json::from_str(&dec).unwrap_or_else(|_| json!({}));
            Ok(Some((provider, cfg)))
        })
        .await
    }

    pub async fn blocklist_mark_target_pushed(&self, id: &str, ok: bool, err: Option<String>, artifacts: Value) {
        let tid = id.to_string();
        let now = Utc::now().timestamp_millis();
        let status = if ok { "ok" } else { "error" };
        let art = artifacts.to_string();
        let _ = self
            .run_db(move |c| {
                c.execute(
                    "UPDATE blocklist_targets SET last_checked = ?1, last_pushed = CASE WHEN ?2='ok' THEN ?1 ELSE last_pushed END, status = ?2, error = ?3, artifacts_json = ?4 WHERE id = ?5",
                    params![now, status, err, art, tid],
                )
                .map_err(db_err)?;
                Ok(())
            })
            .await;
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn media_info_record_probe(
        &self,
        id: &str,
        release_key: &str,
        file: &str,
        path: &str,
        kind: &str,
        reader: &str,
        outcome: &str,
        error: Option<&str>,
        queued_at: i64,
        started_at: Option<i64>,
        finished_at: i64,
        read_ms: i64,
        bytes_read: i64,
        tracks: Option<i64>,
        info_json: Option<&Value>,
        origin: &str,
        size: Option<i64>,
        title: Option<&str>,
    ) -> Result<(), ApiError> {
        let id_s = id.to_string();
        let rk_s = release_key.to_string();
        let file_s = file.to_string();
        let path_s = path.to_string();
        let kind_s = kind.to_string();
        let reader_s = reader.to_string();
        let outcome_s = outcome.to_string();
        let err_s = error.map(str::to_string);
        let info_str = info_json.map(|v| v.to_string());
        let origin_s = origin.to_string();
        let title_s = title.map(str::to_string);

        self.run_db(move |c| {
            c.execute(
                "INSERT OR REPLACE INTO media_info_probes
                 (id, release_key, file, path, kind, reader, outcome, error, queued_at, started_at, finished_at, read_ms, bytes_read, tracks)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
                params![
                    id_s,
                    rk_s,
                    file_s,
                    path_s,
                    kind_s,
                    reader_s,
                    outcome_s,
                    err_s,
                    queued_at,
                    started_at,
                    finished_at,
                    read_ms,
                    bytes_read,
                    tracks,
                ],
            )
            .map_err(db_err)?;

            if let Some(info) = info_str {
                c.execute(
                    "INSERT INTO media_info (release_key, file, origin, kind, release_files, size, title, info_json, version, listed, created_at, updated_at)
                     VALUES (?1,?2,?3,?4,1,?5,?6,?7,1,1,?8,?8)
                     ON CONFLICT(release_key, file, origin) DO UPDATE SET
                       info_json = excluded.info_json,
                       size = COALESCE(excluded.size, media_info.size),
                       title = COALESCE(excluded.title, media_info.title),
                       updated_at = excluded.updated_at",
                    params![rk_s, file_s, origin_s, kind_s, size, title_s, info, finished_at],
                )
                .map_err(db_err)?;
            }
            Ok(())
        })
        .await
    }

    pub async fn media_info_load_cache(&self) -> Result<Vec<(String, String, String, Value)>, ApiError> {
        self.run_db(|c| {
            let mut stmt = c
                .prepare(
                    "SELECT release_key, file, origin, info_json FROM media_info ORDER BY updated_at DESC LIMIT 20000",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                })
                .map_err(db_err)?
                .flatten()
                .filter_map(|(rk, file, origin, info_s)| {
                    serde_json::from_str::<Value>(&info_s)
                        .ok()
                        .map(|info| (rk, file, origin, info))
                })
                .collect();
            Ok(rows)
        })
        .await
    }

    pub async fn media_info_share_batch(
        &self,
        after_key: &str,
        limit: usize,
    ) -> Result<Vec<(String, String, String, Option<i64>, Option<String>, i64, Value)>, ApiError>
    {
        let after = after_key.to_string();
        let lim = limit.clamp(1, 1000) as i64;
        self.run_db(move |c| {
            let mut stmt = c
                .prepare(
                    "SELECT release_key, file, origin, size, title, release_files, info_json
                     FROM media_info
                     WHERE origin IN ('local', 'stremthru') AND release_key > ?1
                     ORDER BY release_key ASC LIMIT ?2",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![after, lim], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<i64>>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, i64>(5)?,
                        r.get::<_, String>(6)?,
                    ))
                })
                .map_err(db_err)?
                .flatten()
                .filter_map(|(rk, file, orig, sz, title, rf, info_s)| {
                    serde_json::from_str::<Value>(&info_s)
                        .ok()
                        .map(|info| (rk, file, orig, sz, title, rf, info))
                })
                .collect();
            Ok(rows)
        })
        .await
    }

    pub async fn media_info_upsert_backfill(
        &self,
        release_key: &str,
        file: &str,
        origin: &str,
        size: Option<i64>,
        info_json: &Value,
    ) -> Result<(), ApiError> {
        let rk_s = release_key.to_string();
        let file_s = file.to_string();
        let origin_s = origin.to_string();
        let info = info_json.to_string();
        let now_ms = Utc::now().timestamp_millis();
        self.run_db(move |c| {
            c.execute(
                "INSERT INTO media_info (release_key, file, origin, kind, release_files, size, title, info_json, version, listed, created_at, updated_at)
                 VALUES (?1,?2,?3,'torrent',1,?4,NULL,?5,1,1,?6,?6)
                 ON CONFLICT(release_key, file, origin) DO UPDATE SET
                   info_json = excluded.info_json,
                   size = COALESCE(excluded.size, media_info.size),
                   updated_at = excluded.updated_at",
                params![rk_s, file_s, origin_s, size, info, now_ms],
            )
            .map_err(db_err)?;
            Ok(())
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn media_info_summary(
        &self,
        ffprobe_path: &str,
        ffprobe_version: Option<String>,
        ffprobe_missing: bool,
        probing: bool,
        lookups: Value,
        probe_on: Vec<String>,
        storing_probes: bool,
        backfill_sources: Vec<String>,
    ) -> Result<Value, ApiError> {
        let ff_path = ffprobe_path.to_string();
        self.run_db(move |c| {
            let now_ms = Utc::now().timestamp_millis();
            let hour_ms = 3_600_000_i64;
            let day_ms = 24 * hour_ms;
            let this_hour = now_ms / hour_ms;
            let day_from = (this_hour - 23) * hour_ms;
            let week_from = now_ms - 7 * day_ms;
            let stored_since = now_ms - day_ms;

            let mut origin_stmt = c
                .prepare(
                    "SELECT origin, SUM(listed), SUM(CASE WHEN created_at >= ?1 THEN listed ELSE 0 END)
                     FROM media_info GROUP BY origin",
                )
                .map_err(db_err)?;
            let by_origin: Vec<Value> = origin_stmt
                .query_map(params![stored_since], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<i64>>(1)?.unwrap_or(0),
                        r.get::<_, Option<i64>>(2)?.unwrap_or(0),
                    ))
                })
                .map_err(db_err)?
                .filter_map(Result::ok)
                .filter(|(_, files, _)| *files > 0)
                .map(|(origin, files, last_day)| {
                    json!({ "origin": origin, "files": files, "lastDay": last_day })
                })
                .collect();
            let stored_total: i64 = by_origin
                .iter()
                .filter_map(|v| v.get("files").and_then(|x| x.as_i64()))
                .sum();
            let stored_last_day: i64 = by_origin
                .iter()
                .filter_map(|v| v.get("lastDay").and_then(|x| x.as_i64()))
                .sum();

            let mut day_counts: HashMap<String, i64> = HashMap::new();
            let mut oc_stmt = c
                .prepare(
                    "SELECT outcome, COUNT(*) FROM media_info_probes WHERE finished_at >= ?1 GROUP BY outcome",
                )
                .map_err(db_err)?;
            for row in oc_stmt
                .query_map(params![day_from], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                })
                .map_err(db_err)?
                .flatten()
            {
                day_counts.insert(row.0, row.1);
            }
            let day_attempts: i64 = day_counts.values().sum();

            let mut durations: Vec<i64> = c
                .prepare(
                    "SELECT read_ms FROM media_info_probes
                     WHERE finished_at >= ?1 AND outcome IN ('stored','sent','applied')
                     ORDER BY read_ms ASC",
                )
                .map_err(db_err)?
                .query_map(params![day_from], |r| r.get::<_, i64>(0))
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();
            let median_ms = if durations.is_empty() {
                Value::Null
            } else {
                json!(durations[durations.len() / 2])
            };
            let p95_ms = if durations.is_empty() {
                Value::Null
            } else {
                let idx = ((durations.len() as f64) * 0.95).floor() as usize;
                let clamped = idx.min(durations.len().saturating_sub(1));
                json!(durations.swap_remove(clamped))
            };

            let mut hour_map: HashMap<i64, i64> = HashMap::new();
            let mut hr_stmt = c
                .prepare(
                    "SELECT CAST(finished_at / ?1 AS INTEGER), COUNT(*) FROM media_info_probes
                     WHERE finished_at >= ?2 GROUP BY 1",
                )
                .map_err(db_err)?;
            for row in hr_stmt
                .query_map(params![hour_ms, day_from], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
                })
                .map_err(db_err)?
                .flatten()
            {
                hour_map.insert(row.0, row.1);
            }
            let hourly: Vec<i64> = (0..24)
                .map(|i| *hour_map.get(&(this_hour - 23 + i)).unwrap_or(&0))
                .collect();

            let mut path_counts: HashMap<String, i64> = HashMap::new();
            let mut wk_stmt = c
                .prepare(
                    "SELECT path, COUNT(*) FROM media_info_probes WHERE finished_at >= ?1 GROUP BY path",
                )
                .map_err(db_err)?;
            for row in wk_stmt
                .query_map(params![week_from], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                })
                .map_err(db_err)?
                .flatten()
            {
                path_counts.insert(row.0, row.1);
            }
            let week_attempts: i64 = path_counts.values().sum();

            let mut recent_ms: Vec<i64> = c
                .prepare(
                    "SELECT read_ms FROM media_info_probes
                     WHERE finished_at >= ?1 AND outcome IN ('stored','sent','applied')
                     ORDER BY finished_at DESC LIMIT 40",
                )
                .map_err(db_err)?
                .query_map(params![week_from], |r| r.get::<_, i64>(0))
                .map_err(db_err)?
                .filter_map(Result::ok)
                .collect();
            recent_ms.reverse();

            let pending: serde_json::Map<String, Value> = backfill_sources
                .iter()
                .map(|s| (s.clone(), json!(0)))
                .collect();
            Ok(json!({
                "stored": {
                    "total": stored_total,
                    "lastDay": stored_last_day,
                    "byOrigin": by_origin,
                },
                "backfill": {
                    "sources": backfill_sources,
                    "pending": pending,
                    "dropped": {},
                },
                "lookups": lookups,
                "day": {
                    "attempts": day_attempts,
                    "stored": *day_counts.get("stored").unwrap_or(&0),
                    "sent": *day_counts.get("sent").unwrap_or(&0),
                    "applied": *day_counts.get("applied").unwrap_or(&0),
                    "empty": *day_counts.get("empty").unwrap_or(&0),
                    "failed": *day_counts.get("failed").unwrap_or(&0),
                    "timeout": *day_counts.get("timeout").unwrap_or(&0),
                    "cancelled": *day_counts.get("cancelled").unwrap_or(&0),
                    "medianMs": median_ms,
                    "p95Ms": p95_ms,
                    "hourly": hourly,
                },
                "week": {
                    "attempts": week_attempts,
                    "byPath": {
                        "stremio": *path_counts.get("stremio").unwrap_or(&0),
                        "jellyfin": *path_counts.get("jellyfin").unwrap_or(&0),
                        "library": *path_counts.get("library").unwrap_or(&0),
                        "shares": *path_counts.get("shares").unwrap_or(&0),
                    },
                },
                "recentMs": recent_ms,
                "ffprobe": {
                    "path": ff_path,
                    "version": ffprobe_version,
                    "missing": ffprobe_missing,
                },
                "probing": probing,
                "probeOn": probe_on,
                "storingProbes": storing_probes,
                "lookupHost": crate::community::lookup_host(),
                "sharing": {
                    "enabled": crate::community::sharing_enabled(),
                    "stored": crate::community::stored_share_status(),
                },
            }))
        })
        .await
    }

    pub async fn media_info_list_probes(
        &self,
        limit: usize,
        offset: usize,
        outcome: Option<String>,
        path: Option<String>,
        kind: Option<String>,
        search: Option<String>,
    ) -> Result<Value, ApiError> {
        let lim = limit.clamp(1, 100);
        self.run_db(move |c| {
            let mut stmt = c
                .prepare(
                    "SELECT id, release_key, file, path, kind, reader, outcome, error, queued_at, started_at, finished_at, bytes_read, tracks
                     FROM media_info_probes ORDER BY finished_at DESC LIMIT 1000",
                )
                .map_err(db_err)?;
            let q = search.as_deref().map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty());
            let mut filtered: Vec<Value> = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, Option<String>>(7)?,
                        r.get::<_, i64>(8)?,
                        r.get::<_, Option<i64>>(9)?,
                        r.get::<_, i64>(10)?,
                        r.get::<_, i64>(11)?,
                        r.get::<_, Option<i64>>(12)?,
                    ))
                })
                .map_err(db_err)?
                .flatten()
                .filter(|(_, rk, file, p, k, _, oc, _, _, _, _, _, _)| {
                    outcome.as_ref().is_none_or(|o| o == oc)
                        && path.as_ref().is_none_or(|pv| pv == p)
                        && kind.as_ref().is_none_or(|kv| kv == k)
                        && q.as_ref().is_none_or(|qv| {
                            rk.to_ascii_lowercase().contains(qv)
                                || file.to_ascii_lowercase().contains(qv)
                        })
                })
                .map(|(id, rk, file, p, k, reader, oc, err, qat, sat, fat, br, tr)| {
                    json!({
                        "id": id,
                        "releaseKey": rk,
                        "file": file,
                        "path": p,
                        "kind": k,
                        "reader": reader,
                        "outcome": oc,
                        "error": err,
                        "queuedAt": qat,
                        "startedAt": sat,
                        "finishedAt": fat,
                        "bytesRead": br,
                        "tracks": tr,
                    })
                })
                .collect();
            let total = filtered.len();
            let items: Vec<Value> = filtered.drain(..).skip(offset).take(lim).collect();
            Ok(json!({ "items": items, "total": total, "capped": total >= 1000 }))
        })
        .await
    }

    pub async fn media_info_list_files(
        &self,
        limit: usize,
        offset: usize,
        kind: Option<String>,
        origin: Option<String>,
        release_filter: Option<String>,
        search: Option<String>,
    ) -> Result<Value, ApiError> {
        let lim = limit.clamp(1, 100);
        self.run_db(move |c| {
            let mut stmt = c
                .prepare(
                    "SELECT release_key, file, origin, kind, release_files, size, title, info_json, version, created_at, updated_at
                     FROM media_info ORDER BY updated_at DESC LIMIT 1000",
                )
                .map_err(db_err)?;
            let q = search.as_deref().map(|s| s.trim().to_ascii_lowercase()).filter(|s| !s.is_empty());
            let mut filtered: Vec<Value> = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, Option<i64>>(5)?,
                        r.get::<_, Option<String>>(6)?,
                        r.get::<_, String>(7)?,
                        r.get::<_, i64>(8)?,
                        r.get::<_, i64>(9)?,
                        r.get::<_, i64>(10)?,
                    ))
                })
                .map_err(db_err)?
                .flatten()
                .filter(|(rk, file, orig, k, _, _, title, _, _, _, _)| {
                    kind.as_ref().is_none_or(|kv| kv == k)
                        && origin.as_ref().is_none_or(|ov| ov == orig)
                        && release_filter.as_ref().is_none_or(|rf| rk.contains(rf))
                        && q.as_ref().is_none_or(|qv| {
                            rk.to_ascii_lowercase().contains(qv)
                                || file.to_ascii_lowercase().contains(qv)
                                || title.as_deref().unwrap_or("").to_ascii_lowercase().contains(qv)
                        })
                })
                .map(|(rk, file, orig, k, rf, sz, title, info_s, ver, cat, uat)| {
                    let info: Value = serde_json::from_str(&info_s).unwrap_or_else(|_| json!({}));
                    json!({
                        "releaseKey": rk,
                        "file": file,
                        "origin": orig,
                        "kind": k,
                        "releaseFiles": rf,
                        "size": sz,
                        "title": title,
                        "nzbName": Value::Null,
                        "info": info,
                        "version": ver,
                        "createdAt": cat,
                        "updatedAt": uat,
                        "keys": [rk],
                    })
                })
                .collect();
            let total = filtered.len();
            let items: Vec<Value> = filtered.drain(..).skip(offset).take(lim).collect();
            Ok(json!({ "items": items, "total": total, "capped": total >= 1000 }))
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn engine_library_upsert(
        &self,
        kind: &str,
        id: &str,
        name: &str,
        category: Option<&str>,
        origin: &str,
        state: &str,
        owner: Option<&str>,
        release_key: Option<&str>,
        source_url: Option<&str>,
        magnet: Option<&str>,
        is_private: bool,
        kept: bool,
        client_added: bool,
        total_size: u64,
        files: Vec<EngineLibraryFileTuple>,
    ) -> Result<(), ApiError> {
        let now_ms = Utc::now().timestamp_millis();
        let k_s = kind.to_string();
        let id_s = id.to_string();
        let nm_s = name.to_string();
        let cat_s = category.map(str::to_string);
        let org_s = origin.to_string();
        let st_s = state.to_string();
        let own_s = owner.map(str::to_string);
        let rk_s = release_key.map(str::to_string);
        let src_s = source_url.map(str::to_string);
        let mag_s = magnet.map(str::to_string);
        let sz_i = total_size as i64;
        self.run_db(move |c| {
            c.execute(
                "INSERT INTO engine_library (
                    id, kind, name, category, origin, state, owner, release_key, source_url, magnet,
                    is_private, kept, protected, hidden, client_added, total_size, added_at, last_used_at
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,0,0,?13,?14,?15,?15)
                 ON CONFLICT(kind, id) DO UPDATE SET
                   name = excluded.name,
                   category = COALESCE(excluded.category, engine_library.category),
                   state = excluded.state,
                   total_size = CASE WHEN excluded.total_size > 0 THEN excluded.total_size ELSE engine_library.total_size END,
                   last_used_at = excluded.last_used_at",
                params![
                    id_s,
                    k_s,
                    nm_s,
                    cat_s,
                    org_s,
                    st_s,
                    own_s,
                    rk_s,
                    src_s,
                    mag_s,
                    if is_private { 1 } else { 0 },
                    if kept { 1 } else { 0 },
                    if client_added { 1 } else { 0 },
                    sz_i,
                    now_ms,
                ],
            )
            .map_err(db_err)?;

            if !files.is_empty() {
                c.execute(
                    "DELETE FROM engine_library_files WHERE kind = ?1 AND job_id = ?2",
                    params![k_s, id_s],
                )
                .map_err(db_err)?;
                for (idx, (fpath, fname, fsize, murl, segs)) in files.into_iter().enumerate() {
                    c.execute(
                        "INSERT INTO engine_library_files (kind, job_id, file_index, path, name, size, media_url, segments_json)
                         VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                        params![k_s, id_s, idx as i64, fpath, fname, fsize as i64, murl, segs],
                    )
                    .map_err(db_err)?;
                }
            }
            Ok(())
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn engine_library_list(
        &self,
        kind: Option<String>,
        states: Vec<String>,
        search: Option<String>,
        sort: Option<String>,
        dir: Option<String>,
        limit: usize,
        offset: usize,
    ) -> Result<Value, ApiError> {
        let lim = limit.clamp(1, 200);
        self.run_db(move |c| {
            let mut stmt = c
                .prepare(
                    "SELECT id, kind, name, category, origin, state, fail_reason, owner, release_key,
                            source_url, magnet, is_private, kept, protected, hidden, client_added,
                            total_size, added_at, last_used_at
                     FROM engine_library",
                )
                .map_err(db_err)?;
            let q_low = search
                .as_deref()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty());

            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<String>>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, Option<String>>(6)?,
                        r.get::<_, Option<String>>(7)?,
                        r.get::<_, Option<String>>(8)?,
                        r.get::<_, Option<String>>(9)?,
                        r.get::<_, Option<String>>(10)?,
                        r.get::<_, i64>(11)? != 0,
                        r.get::<_, i64>(12)? != 0,
                        r.get::<_, i64>(13)? != 0,
                        r.get::<_, i64>(14)? != 0,
                        r.get::<_, i64>(15)? != 0,
                        r.get::<_, i64>(16)?,
                        r.get::<_, i64>(17)?,
                        r.get::<_, i64>(18)?,
                    ))
                })
                .map_err(db_err)?;

            let mut list = Vec::new();
            for item in rows.flatten() {
                if let Some(ref kf) = kind {
                    if !kf.is_empty() && kf != &item.1 {
                        continue;
                    }
                }
                if !states.is_empty() && !states.contains(&item.5) {
                    continue;
                }
                if let Some(ref q) = q_low {
                    if !item.2.to_ascii_lowercase().contains(q)
                        && !item.0.to_ascii_lowercase().contains(q)
                    {
                        continue;
                    }
                }
                let fcount: i64 = c
                    .query_row(
                        "SELECT COUNT(*) FROM engine_library_files WHERE kind = ?1 AND job_id = ?2",
                        params![item.1, item.0],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                let rk = item
                    .8
                    .clone()
                    .unwrap_or_else(|| format!("{}:{}", if item.1 == "torrent" { "btih" } else { "nh1" }, item.0));
                let mut obj = json!({
                    "id": item.0,
                    "kind": item.1,
                    "name": item.2,
                    "size": item.16,
                    "state": item.5,
                    "origin": item.4,
                    "failReason": item.6,
                    "owner": item.7,
                    "category": item.3,
                    "addedAt": item.17,
                    "lastUsedAt": item.18,
                    "hidden": item.14,
                    "protected": item.13,
                    "files": fcount,
                    "probeableFiles": fcount,
                    "probedFiles": 0,
                    "releaseKeys": [rk],
                    "blocked": false,
                });
                if let Some(map) = obj.as_object_mut() {
                    if item.1 == "torrent" {
                        map.insert(
                            "torrent".to_string(),
                            json!({
                                "private": item.11,
                                "kept": item.12,
                                "magnet": item.10.unwrap_or_else(|| format!("magnet:?xt=urn:btih:{}", item.0)),
                            }),
                        );
                    } else {
                        map.insert(
                            "usenet".to_string(),
                            json!({
                                "nzbHash": item.0,
                                "nzbName": item.2,
                                "nzbUrl": item.9,
                                "status": item.5,
                                "size": item.16,
                                "category": item.3,
                                "addedAt": item.17,
                                "lastUsedAt": item.18,
                                "hidden": item.14,
                                "protected": item.13,
                                "client": item.15,
                            }),
                        );
                    }
                }
                list.push((item.2, item.16, item.17, item.18, obj));
            }

            let asc = dir.as_deref() == Some("asc");
            match sort.as_deref() {
                Some("name") => list.sort_unstable_by_key(|a| a.0.to_ascii_lowercase()),
                Some("size") => list.sort_unstable_by_key(|a| a.1),
                Some("added") => list.sort_unstable_by_key(|a| a.2),
                _ => list.sort_unstable_by_key(|a| a.3),
            }
            if !asc {
                list.reverse();
            }
            let total = list.len();
            let items: Vec<Value> = list
                .into_iter()
                .skip(offset)
                .take(lim)
                .map(|(_, _, _, _, v)| v)
                .collect();
            Ok(json!({ "items": items, "total": total }))
        })
        .await
    }

    pub async fn engine_library_set_protected(
        &self,
        kind: &str,
        id: &str,
        protected: bool,
    ) -> Result<bool, ApiError> {
        let k = kind.to_string();
        let i = id.to_string();
        self.run_db(move |c| {
            let n = c
                .execute(
                    "UPDATE engine_library SET protected = ?1 WHERE kind = ?2 AND id = ?3",
                    params![if protected { 1 } else { 0 }, k, i],
                )
                .map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    pub async fn engine_library_set_kept(&self, id: &str, kept: bool) -> Result<bool, ApiError> {
        let i = id.to_string();
        self.run_db(move |c| {
            let n = c
                .execute(
                    "UPDATE engine_library SET kept = ?1 WHERE kind = 'torrent' AND id = ?2",
                    params![if kept { 1 } else { 0 }, i],
                )
                .map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    pub async fn engine_library_set_state(
        &self,
        kind: &str,
        id: &str,
        state: &str,
    ) -> Result<bool, ApiError> {
        let k = kind.to_string();
        let i = id.to_string();
        let s = state.to_string();
        self.run_db(move |c| {
            let n = c
                .execute(
                    "UPDATE engine_library SET state = ?1 WHERE kind = ?2 AND id = ?3",
                    params![s, k, i],
                )
                .map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    pub async fn engine_library_hide(&self, kind: &str, id: &str) -> Result<bool, ApiError> {
        let k = kind.to_string();
        let i = id.to_string();
        self.run_db(move |c| {
            let n = c
                .execute(
                    "UPDATE engine_library SET hidden = 1 WHERE kind = ?1 AND id = ?2",
                    params![k, i],
                )
                .map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    pub async fn engine_library_delete(&self, kind: &str, id: &str) -> Result<bool, ApiError> {
        let k = kind.to_string();
        let i = id.to_string();
        self.run_db(move |c| {
            let _ = c.execute(
                "DELETE FROM engine_library_files WHERE kind = ?1 AND job_id = ?2",
                params![k, i],
            );
            let n = c
                .execute(
                    "DELETE FROM engine_library WHERE kind = ?1 AND id = ?2",
                    params![k, i],
                )
                .map_err(db_err)?;
            Ok(n > 0)
        })
        .await
    }

    pub async fn engine_library_clear(&self, kind: &str) -> Result<usize, ApiError> {
        let k = kind.to_string();
        self.run_db(move |c| {
            let _ = c.execute("DELETE FROM engine_library_files WHERE kind = ?1", params![k]);
            c.execute("DELETE FROM engine_library WHERE kind = ?1", params![k])
                .map_err(db_err)
        })
        .await
    }

    pub async fn engine_library_prune_unkept(&self, max_age_secs: i64) -> Result<usize, ApiError> {
        let cutoff = Utc::now().timestamp_millis() - max_age_secs.max(60) * 1000;
        self.run_db(move |c| {
            let _ = c.execute(
                "DELETE FROM engine_library_files
                 WHERE (kind, job_id) IN (
                    SELECT kind, id FROM engine_library
                    WHERE kept = 0 AND protected = 0 AND last_used_at < ?1
                 )",
                params![cutoff],
            );
            c.execute(
                "DELETE FROM engine_library WHERE kept = 0 AND protected = 0 AND last_used_at < ?1",
                params![cutoff],
            )
            .map_err(db_err)
        })
        .await
    }

    pub async fn engine_library_get_files(
        &self,
        kind: &str,
        id: &str,
    ) -> Result<Vec<(i64, String, String, u64, Option<String>, Option<String>)>, ApiError> {
        let k = kind.to_string();
        let i = id.to_string();
        self.run_db(move |c| {
            let mut stmt = c
                .prepare(
                    "SELECT file_index, path, name, size, media_url, segments_json
                     FROM engine_library_files WHERE kind = ?1 AND job_id = ?2 ORDER BY file_index ASC",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![k, i], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)?.max(0) as u64,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, Option<String>>(5)?,
                    ))
                })
                .map_err(db_err)?
                .flatten()
                .collect();
            Ok(rows)
        })
        .await
    }

    pub async fn engine_library_get_item(
        &self,
        kind: &str,
        id: &str,
    ) -> Result<Option<(String, Option<String>, String, i64, bool, bool, i64)>, ApiError> {
        let k = kind.to_string();
        let i = id.to_string();
        self.run_db(move |c| {
            c.query_row(
                "SELECT name, category, state, total_size, kept, hidden, added_at FROM engine_library WHERE kind = ?1 AND id = ?2",
                params![k, i],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, i64>(4)? != 0,
                        r.get::<_, i64>(5)? != 0,
                        r.get::<_, i64>(6)?,
                    ))
                },
            )
            .optional()
            .map_err(db_err)
        })
        .await
    }

    pub async fn engine_library_share_jobs(
        &self,
        kind: &str,
    ) -> Result<Vec<(String, String, Option<String>, bool, bool, i64)>, ApiError> {
        let k = kind.to_string();
        self.run_db(move |c| {
            let mut stmt = c
                .prepare(
                    "SELECT id, name, category, client_added, hidden, added_at FROM engine_library WHERE kind = ?1 ORDER BY added_at DESC",
                )
                .map_err(db_err)?;
            let rows = stmt
                .query_map(params![k], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, i64>(3)? != 0,
                        r.get::<_, i64>(4)? != 0,
                        r.get::<_, i64>(5)?,
                    ))
                })
                .map_err(db_err)?
                .flatten()
                .collect();
            Ok(rows)
        })
        .await
    }

    pub async fn engine_library_counts(&self) -> Result<(usize, usize, usize, i64), ApiError> {
        self.run_db(|c| {
            let usenet: i64 = c
                .query_row("SELECT COUNT(*) FROM engine_library WHERE kind = 'usenet'", [], |r| r.get(0))
                .unwrap_or(0);
            let torrent: i64 = c
                .query_row("SELECT COUNT(*) FROM engine_library WHERE kind = 'torrent'", [], |r| r.get(0))
                .unwrap_or(0);
            let kept: i64 = c
                .query_row("SELECT COUNT(*) FROM engine_library WHERE kind = 'torrent' AND kept = 1", [], |r| r.get(0))
                .unwrap_or(0);
            let disk_bytes: i64 = c
                .query_row("SELECT COALESCE(SUM(total_size), 0) FROM engine_library", [], |r| r.get(0))
                .unwrap_or(0);
            Ok((usenet as usize, torrent as usize, kept as usize, disk_bytes))
        })
        .await
    }
}
