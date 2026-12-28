use chrono::{DateTime, Utc};
use dashmap::DashMap;
use once_cell::sync::Lazy;
use regex::RegexBuilder;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::ffi::CString;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

use crate::config::GLOBAL_CONFIG;

// ============================================================================
// Log Ring Buffer (pino-compatible NDJSON records for Dashboard /logs & SSE)
// ============================================================================

const LOG_RING_CAPACITY: usize = 10_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogRecord {
    pub seq: u64,
    pub line: String,
    #[serde(skip_serializing)]
    pub time_ms: i64,
    #[serde(skip_serializing)]
    pub level: String,
    #[serde(skip_serializing)]
    pub module: Option<String>,
}

#[derive(Debug, Default, Clone)]
pub struct LogQuery {
    pub q: Option<String>,
    pub regex: bool,
    pub levels: Option<Vec<String>>,
    pub modules: Option<Vec<String>>,
    pub since: Option<u64>,
    pub until: Option<u64>,
    pub limit: Option<usize>,
    pub descending: bool,
}

pub struct CompiledLogFilter {
    pub query: LogQuery,
    rx: Option<regex::Regex>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LogQueryResult {
    pub logs: Vec<LogRecord>,
    pub next_seq: u64,
    pub buffer_stats: LogBufferStats,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LogBufferStats {
    pub count: usize,
    pub capacity: usize,
    pub oldest_seq: Option<u64>,
    pub newest_seq: Option<u64>,
}

pub struct LogRingBuffer {
    records: Mutex<VecDeque<LogRecord>>,
    next_seq: AtomicU64,
    pub sender: broadcast::Sender<LogRecord>,
}

impl LogRingBuffer {
    fn new() -> Self {
        let (sender, _) = broadcast::channel(1024);
        Self {
            records: Mutex::new(VecDeque::with_capacity(1024)),
            next_seq: AtomicU64::new(1),
            sender,
        }
    }

    /// Pushes a structured log entry formatted as pino-style JSON so the frontend
    /// log viewer & overview widget parse `level`, `time`, `module`, and `msg`.
    pub fn push_event(
        &self,
        level: &str,
        module: Option<&str>,
        msg: &str,
        extra: Option<serde_json::Map<String, serde_json::Value>>,
    ) -> LogRecord {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let now = Utc::now();
        let norm_level = level.to_ascii_lowercase();
        let mut obj = serde_json::Map::new();
        obj.insert("level".to_string(), serde_json::json!(norm_level));
        obj.insert("time".to_string(), serde_json::json!(now.to_rfc3339()));
        if let Some(m) = module.filter(|s| !s.is_empty()) {
            obj.insert("module".to_string(), serde_json::json!(m));
        }
        obj.insert("msg".to_string(), serde_json::json!(msg));
        if let Some(fields) = extra {
            for (k, v) in fields {
                if !matches!(k.as_str(), "level" | "time" | "module" | "msg") {
                    obj.insert(k, v);
                }
            }
        }
        let line = serde_json::Value::Object(obj).to_string();
        let rec = LogRecord {
            seq,
            line,
            time_ms: now.timestamp_millis(),
            level: norm_level,
            module: module.map(|s| s.to_string()),
        };

        if let Ok(mut guard) = self.records.lock() {
            if guard.len() >= LOG_RING_CAPACITY {
                guard.pop_front();
            }
            guard.push_back(rec.clone());
        }
        let _ = self.sender.send(rec.clone());
        rec
    }

    pub fn matches(rec: &LogRecord, query: &LogQuery, compiled_regex: Option<&regex::Regex>) -> bool {
        if let Some(since) = query.since {
            if rec.seq <= since {
                return false;
            }
        }
        if let Some(until) = query.until {
            if rec.seq > until {
                return false;
            }
        }
        if let Some(ref levels) = query.levels {
            if !levels.is_empty() && !levels.iter().any(|l| l.eq_ignore_ascii_case(&rec.level)) {
                return false;
            }
        }
        if let Some(ref mods) = query.modules {
            if !mods.is_empty() {
                let rec_mod = rec.module.as_deref().unwrap_or("");
                if !mods.iter().any(|m| rec_mod.eq_ignore_ascii_case(m) || rec_mod.contains(m)) {
                    return false;
                }
            }
        }
        if let Some(rx) = compiled_regex {
            if !rx.is_match(&rec.line) {
                return false;
            }
        } else if let Some(ref needle) = query.q {
            if !needle.is_empty() && !rec.line.to_ascii_lowercase().contains(&needle.to_ascii_lowercase()) {
                return false;
            }
        }
        true
    }

    pub fn compile_regex(query: &LogQuery) -> Option<regex::Regex> {
        if !query.regex {
            return None;
        }
        query.q.as_deref().filter(|s| !s.is_empty()).and_then(|pat| {
            RegexBuilder::new(pat)
                .case_insensitive(true)
                .size_limit(1 << 20)
                .build()
                .ok()
        })
    }

    pub fn prepare_filter(query: LogQuery) -> CompiledLogFilter {
        let rx = Self::compile_regex(&query);
        CompiledLogFilter { query, rx }
    }

    pub fn matches_prepared(rec: &LogRecord, filter: &CompiledLogFilter) -> bool {
        Self::matches(rec, &filter.query, filter.rx.as_ref())
    }

    pub fn query(&self, q: &LogQuery) -> LogQueryResult {
        let rx = Self::compile_regex(q);
        let limit = q.limit.unwrap_or(500).clamp(1, LOG_RING_CAPACITY);
        let guard = self.records.lock().expect("log ring lock");
        let oldest_seq = guard.front().map(|r| r.seq);
        let newest_seq = guard.back().map(|r| r.seq);
        let count = guard.len();

        let mut matched: Vec<LogRecord> = if q.descending {
            guard
                .iter()
                .rev()
                .filter(|r| Self::matches(r, q, rx.as_ref()))
                .take(limit)
                .cloned()
                .collect()
        } else {
            let all: Vec<LogRecord> = guard
                .iter()
                .filter(|r| Self::matches(r, q, rx.as_ref()))
                .cloned()
                .collect();
            if all.len() > limit {
                all[all.len() - limit..].to_vec()
            } else {
                all
            }
        };

        let next_seq = newest_seq.unwrap_or(0);
        if matched.is_empty() {
            matched = Vec::new();
        }
        LogQueryResult {
            logs: matched,
            next_seq,
            buffer_stats: LogBufferStats {
                count,
                capacity: LOG_RING_CAPACITY,
                oldest_seq,
                newest_seq,
            },
        }
    }

    pub fn clear(&self) {
        if let Ok(mut guard) = self.records.lock() {
            guard.clear();
        }
    }
}

pub static LOG_RING: Lazy<LogRingBuffer> = Lazy::new(LogRingBuffer::new);

// ============================================================================
// Host & Process System Metrics (Pure Linux /proc + statvfs, 1s cache, 5m history)
// ============================================================================

const HISTORY_MAX_SAMPLES: usize = 60;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CpuMetrics {
    pub cores: usize,
    pub model: String,
    pub loadavg: Option<[f64; 3]>,
    pub per_core: Vec<u8>,
    pub total: u8,
    pub process: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryMetrics {
    pub total: u64,
    pub used: u64,
    pub free: u64,
    pub heap_used: u64,
    pub heap_total: u64,
    pub external: u64,
    pub rss: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiskMetrics {
    pub path: String,
    pub total: u64,
    pub used: u64,
    pub free: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessMetrics {
    pub uptime_sec: u64,
    pub node_version: String,
    pub pid: u32,
    pub platform: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineUsage {
    pub cpu: u8,
    pub rss: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemMetrics {
    pub ts: i64,
    pub cpu: CpuMetrics,
    pub memory: MemoryMetrics,
    pub disk: Option<DiskMetrics>,
    pub process: ProcessMetrics,
    pub engine: Option<EngineUsage>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SampleCpu {
    pub total: u8,
    pub process: u8,
    pub per_core: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SampleMemory {
    pub used: u64,
    pub heap_used: u64,
    pub heap_total: u64,
    pub external: u64,
    pub rss: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricsSample {
    pub ts: i64,
    pub cpu: SampleCpu,
    pub memory: SampleMemory,
    pub engine: Option<EngineUsage>,
}

#[derive(Debug, Clone, Copy)]
struct CpuTimes {
    idle: u64,
    total: u64,
}

struct MetricsState {
    started_at_ms: i64,
    last_cpus: Option<Vec<CpuTimes>>,
    last_proc: Option<(u64, i64)>,
    cached: Option<(i64, SystemMetrics)>,
    history: VecDeque<MetricsSample>,
    cpu_model: Option<String>,
    platform_str: Option<String>,
}

impl MetricsState {
    fn new() -> Self {
        Self {
            started_at_ms: Utc::now().timestamp_millis(),
            last_cpus: None,
            last_proc: None,
            cached: None,
            history: VecDeque::with_capacity(HISTORY_MAX_SAMPLES),
            cpu_model: None,
            platform_str: None,
        }
    }
}

pub struct SystemMetricsCollector {
    state: Mutex<MetricsState>,
}

impl SystemMetricsCollector {
    fn new() -> Self {
        Self {
            state: Mutex::new(MetricsState::new()),
        }
    }

    pub fn snapshot(&self) -> SystemMetrics {
        let now_ms = Utc::now().timestamp_millis();
        let mut guard = self.state.lock().expect("metrics state lock");
        if let Some((at, ref cached)) = guard.cached {
            if now_ms - at < 1000 {
                return cached.clone();
            }
        }

        let cur_cpus = read_proc_cpus();
        let per_core: Vec<u8> = cur_cpus
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let Some(prev) = guard.last_cpus.as_ref().and_then(|v| v.get(i)) else {
                    return 0;
                };
                let d_total = c.total.saturating_sub(prev.total);
                let d_idle = c.idle.saturating_sub(prev.idle);
                if d_total == 0 {
                    return 0;
                }
                let pct = ((d_total.saturating_sub(d_idle)) as f64 / d_total as f64) * 100.0;
                pct.round().clamp(0.0, 100.0) as u8
            })
            .collect();
        let cores = cur_cpus.len().max(1);
        guard.last_cpus = Some(cur_cpus);

        let total_cpu: u8 = if per_core.is_empty() {
            0
        } else {
            let sum: usize = per_core.iter().map(|v| *v as usize).sum();
            (sum / per_core.len()).min(100) as u8
        };

        let proc_ticks = read_proc_self_cpu_ticks();
        let process_cpu = if let (Some(ticks), Some((prev_ticks, prev_ts))) = (proc_ticks, guard.last_proc) {
            let dt_ms = (now_ms - prev_ts).max(1) as f64;
            let clk_tck = clk_tck_hz().max(1) as f64;
            let d_cpu_sec = ticks.saturating_sub(prev_ticks) as f64 / clk_tck;
            let wall_sec = dt_ms / 1000.0;
            let pct = (d_cpu_sec / wall_sec / cores as f64) * 100.0;
            pct.round().clamp(0.0, 100.0) as u8
        } else {
            0
        };
        if let Some(ticks) = proc_ticks {
            guard.last_proc = Some((ticks, now_ms));
        }

        if guard.cpu_model.is_none() {
            guard.cpu_model = Some(read_cpu_model());
        }
        if guard.platform_str.is_none() {
            guard.platform_str = Some(read_platform());
        }

        let (mem_total, mem_free) = read_proc_meminfo();
        let mem_used = mem_total.saturating_sub(mem_free);
        let rss = read_proc_self_rss().unwrap_or(0);

        let metrics = SystemMetrics {
            ts: now_ms,
            cpu: CpuMetrics {
                cores,
                model: guard.cpu_model.clone().unwrap_or_else(|| "unknown".to_string()),
                loadavg: read_loadavg(),
                per_core,
                total: total_cpu,
                process: process_cpu,
            },
            memory: MemoryMetrics {
                total: mem_total,
                used: mem_used,
                free: mem_free,
                heap_used: rss,
                heap_total: rss,
                external: 0,
                rss,
            },
            disk: read_statvfs("/"),
            process: ProcessMetrics {
                uptime_sec: ((now_ms - guard.started_at_ms).max(0) / 1000) as u64,
                node_version: "rust-native".to_string(),
                pid: std::process::id(),
                platform: guard.platform_str.clone().unwrap_or_else(|| "Linux".to_string()),
            },
            engine: None,
        };

        guard.cached = Some((now_ms, metrics.clone()));
        metrics
    }

    pub fn record_sample(&self) {
        let m = self.snapshot();
        let mut guard = self.state.lock().expect("metrics state lock");
        if guard.history.back().map(|s| s.ts) == Some(m.ts) {
            return;
        }
        let sample = MetricsSample {
            ts: m.ts,
            cpu: SampleCpu {
                total: m.cpu.total,
                process: m.cpu.process,
                per_core: m.cpu.per_core.clone(),
            },
            memory: SampleMemory {
                used: m.memory.used,
                heap_used: m.memory.heap_used,
                heap_total: m.memory.heap_total,
                external: m.memory.external,
                rss: m.memory.rss,
            },
            engine: m.engine.clone(),
        };
        if guard.history.len() >= HISTORY_MAX_SAMPLES {
            guard.history.pop_front();
        }
        guard.history.push_back(sample);
    }

    pub fn history(&self) -> Vec<MetricsSample> {
        let guard = self.state.lock().expect("metrics state lock");
        guard.history.iter().cloned().collect()
    }
}

pub static SYSTEM_METRICS: Lazy<SystemMetricsCollector> = Lazy::new(SystemMetricsCollector::new);

fn clk_tck_hz() -> u64 {
    let val = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    if val > 0 { val as u64 } else { 100 }
}

fn read_proc_cpus() -> Vec<CpuTimes> {
    let Ok(raw) = std::fs::read_to_string("/proc/stat") else {
        return vec![CpuTimes { idle: 0, total: 0 }];
    };
    let mut out = Vec::new();
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("cpu") {
            let mut chars = rest.chars();
            if chars.next().map(|c| c.is_ascii_digit()).unwrap_or(false) {
                let nums: Vec<u64> = line
                    .split_whitespace()
                    .skip(1)
                    .filter_map(|s| s.parse::<u64>().ok())
                    .collect();
                if nums.len() >= 4 {
                    let idle = nums[3] + nums.get(4).copied().unwrap_or(0);
                    let total: u64 = nums.iter().sum();
                    out.push(CpuTimes { idle, total });
                }
            }
        }
    }
    if out.is_empty() {
        out.push(CpuTimes { idle: 0, total: 0 });
    }
    out
}

fn read_proc_self_cpu_ticks() -> Option<u64> {
    let raw = std::fs::read_to_string("/proc/self/stat").ok()?;
    let rparen = raw.rfind(')')?;
    let after = raw.get(rparen + 2..)?;
    let fields: Vec<&str> = after.split_whitespace().collect();
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    Some(utime + stime)
}

fn read_proc_self_rss() -> Option<u64> {
    let raw = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb * 1024);
        }
    }
    None
}

fn read_proc_meminfo() -> (u64, u64) {
    let Ok(raw) = std::fs::read_to_string("/proc/meminfo") else {
        return (0, 0);
    };
    let mut total = 0u64;
    let mut available = None;
    let mut free = 0u64;
    for line in raw.lines() {
        if let Some(v) = line.strip_prefix("MemTotal:") {
            total = v.split_whitespace().next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0) * 1024;
        } else if let Some(v) = line.strip_prefix("MemAvailable:") {
            available = v.split_whitespace().next().and_then(|s| s.parse::<u64>().ok()).map(|k| k * 1024);
        } else if let Some(v) = line.strip_prefix("MemFree:") {
            free = v.split_whitespace().next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0) * 1024;
        }
    }
    (total, available.unwrap_or(free))
}

fn read_loadavg() -> Option<[f64; 3]> {
    let raw = std::fs::read_to_string("/proc/loadavg").ok()?;
    let mut parts = raw.split_whitespace();
    let a = parts.next()?.parse().ok()?;
    let b = parts.next()?.parse().ok()?;
    let c = parts.next()?.parse().ok()?;
    Some([a, b, c])
}

fn read_cpu_model() -> String {
    if let Ok(raw) = std::fs::read_to_string("/proc/cpuinfo") {
        for line in raw.lines() {
            if let Some((k, v)) = line.split_once(':') {
                let key = k.trim();
                if matches!(key, "model name" | "Model" | "Hardware") {
                    let val = v.trim();
                    if !val.is_empty() {
                        return val.to_string();
                    }
                }
            }
        }
    }
    std::env::consts::ARCH.to_string()
}

fn read_platform() -> String {
    let rel = std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| std::env::consts::ARCH.to_string());
    format!("{} {}", std::env::consts::OS, rel)
}

fn read_statvfs(path: &str) -> Option<DiskMetrics> {
    let c_path = CString::new(path).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return None;
    }
    let frsize = if stat.f_frsize > 0 {
        stat.f_frsize as u64
    } else {
        stat.f_bsize as u64
    };
    let total = (stat.f_blocks as u64).saturating_mul(frsize);
    let free = (stat.f_bavail as u64).saturating_mul(frsize);
    Some(DiskMetrics {
        path: path.to_string(),
        total,
        used: total.saturating_sub(free),
        free,
    })
}

// ============================================================================
// Live Stream Sessions & Bans Tracker (for /proxy/* and Dashboard Streams)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveStreamSession {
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
    pub active_reads: usize,
    pub activity: String,
    pub idle_ms: i64,
    pub start: u64,
    pub current_bytes: u64,
    pub bytes_per_sec: u64,
    pub instance_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveStreamsSummary {
    pub streaming: usize,
    pub paused: usize,
    pub idle: usize,
    pub total_bytes_per_sec: u64,
    pub connection_limit: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveStreamsSnapshot {
    pub streams: Vec<LiveStreamSession>,
    pub summary: LiveStreamsSummary,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamBanRecord {
    pub id: String,
    pub scope: String,
    pub username: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub created_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
}

struct ActiveStreamInternal {
    session: LiveStreamSession,
    bytes_since_tick: u64,
    last_tick_ms: i64,
    cancelled: Arc<AtomicBool>,
}

pub struct StreamTracker {
    pub instance_id: String,
    active: DashMap<String, Arc<Mutex<ActiveStreamInternal>>>,
    bans: DashMap<String, StreamBanRecord>,
}

impl StreamTracker {
    fn new() -> Self {
        Self {
            instance_id: uuid::Uuid::new_v4().to_string(),
            active: DashMap::new(),
            bans: DashMap::new(),
        }
    }

    pub fn load_bans(&self, list: Vec<StreamBanRecord>) {
        self.bans.clear();
        let now = Utc::now().timestamp_millis();
        for ban in list {
            if ban.expires_at.map(|e| e > now).unwrap_or(true) {
                self.bans.insert(ban.id.clone(), ban);
            }
        }
    }

    pub fn insert_ban(&self, ban: StreamBanRecord) {
        self.bans.insert(ban.id.clone(), ban);
    }

    pub fn remove_ban(&self, id: &str) -> bool {
        self.bans.remove(id).is_some()
    }

    pub fn list_bans(&self) -> Vec<StreamBanRecord> {
        let now = Utc::now().timestamp_millis();
        self.bans.retain(|_, b| b.expires_at.map(|e| e > now).unwrap_or(true));
        self.bans.iter().map(|r| r.value().clone()).collect()
    }

    pub fn is_banned(&self, username: &str, target_key: &str) -> Option<StreamBanRecord> {
        let now = Utc::now().timestamp_millis();
        for entry in self.bans.iter() {
            let b = entry.value();
            if b.expires_at.map(|e| e <= now).unwrap_or(false) {
                continue;
            }
            if b.username == username {
                if b.scope == "user" {
                    return Some(b.clone());
                }
                if b.scope == "target" && b.target_key.as_deref() == Some(target_key) {
                    return Some(b.clone());
                }
            }
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    pub fn start_session(
        &self,
        id: String,
        transport: &str,
        username: &str,
        client_ip: Option<String>,
        target_key: &str,
        filename: Option<String>,
        display_url: Option<String>,
        size: u64,
        start_offset: u64,
    ) -> Arc<AtomicBool> {
        let now = Utc::now().timestamp_millis();
        let cancelled = Arc::new(AtomicBool::new(false));
        let entry = Arc::new(Mutex::new(ActiveStreamInternal {
            session: LiveStreamSession {
                id: id.clone(),
                transport: transport.to_string(),
                username: username.to_string(),
                client_ip,
                target_key: target_key.to_string(),
                filename,
                display_url,
                size,
                bytes_served: 0,
                requests: 1,
                started_at: now,
                last_seen_at: now,
                active_reads: 1,
                activity: "streaming".to_string(),
                idle_ms: 0,
                start: start_offset,
                current_bytes: 0,
                bytes_per_sec: 0,
                instance_id: self.instance_id.clone(),
            },
            bytes_since_tick: 0,
            last_tick_ms: now,
            cancelled: Arc::clone(&cancelled),
        }));
        self.active.insert(id, entry);
        cancelled
    }

    pub fn record_bytes(&self, id: &str, bytes: usize) {
        if let Some(entry) = self.active.get(id) {
            if let Ok(mut g) = entry.lock() {
                let now = Utc::now().timestamp_millis();
                g.session.bytes_served = g.session.bytes_served.saturating_add(bytes as u64);
                g.session.current_bytes = g.session.bytes_served;
                g.session.last_seen_at = now;
                g.session.idle_ms = 0;
                g.bytes_since_tick = g.bytes_since_tick.saturating_add(bytes as u64);
                let dt = now - g.last_tick_ms;
                if dt >= 1000 {
                    g.session.bytes_per_sec = (g.bytes_since_tick * 1000) / (dt as u64).max(1);
                    g.bytes_since_tick = 0;
                    g.last_tick_ms = now;
                }
            }
        }
    }

    pub fn finish_session(&self, id: &str) -> Option<(LiveStreamSession, &'static str)> {
        let (_, arc) = self.active.remove(id)?;
        let g = arc.lock().ok()?;
        let reason = if g.cancelled.load(Ordering::Relaxed) {
            "stopped"
        } else {
            "idle"
        };
        Some((g.session.clone(), reason))
    }

    pub fn stop_session(&self, id: &str) -> bool {
        if let Some(entry) = self.active.get(id) {
            if let Ok(g) = entry.lock() {
                g.cancelled.store(true, Ordering::Relaxed);
                return true;
            }
        }
        false
    }

    pub fn stop_user_streams(&self, username: &str, target_key: Option<&str>) -> usize {
        let mut stopped = 0;
        for entry in self.active.iter() {
            if let Ok(g) = entry.lock() {
                if g.session.username == username
                    && target_key.map(|t| t == g.session.target_key).unwrap_or(true)
                {
                    g.cancelled.store(true, Ordering::Relaxed);
                    stopped += 1;
                }
            }
        }
        stopped
    }

    pub fn snapshot(&self) -> LiveStreamsSnapshot {
        let now = Utc::now().timestamp_millis();
        let mut streams = Vec::new();
        let mut streaming = 0usize;
        let mut paused = 0usize;
        let mut idle = 0usize;
        let mut total_bps = 0u64;

        for entry in self.active.iter() {
            if let Ok(mut g) = entry.lock() {
                let dt = now - g.last_tick_ms;
                if dt >= 1500 {
                    g.session.bytes_per_sec = (g.bytes_since_tick * 1000) / (dt as u64).max(1);
                    g.bytes_since_tick = 0;
                    g.last_tick_ms = now;
                }
                g.session.idle_ms = (now - g.session.last_seen_at).max(0);
                if g.session.bytes_per_sec > 0 || g.session.idle_ms < 2000 {
                    g.session.activity = "streaming".to_string();
                    streaming += 1;
                } else if g.session.active_reads > 0 {
                    g.session.activity = "paused".to_string();
                    paused += 1;
                } else {
                    g.session.activity = "idle".to_string();
                    idle += 1;
                }
                total_bps = total_bps.saturating_add(g.session.bytes_per_sec);
                streams.push(g.session.clone());
            }
        }

        LiveStreamsSnapshot {
            streams,
            summary: LiveStreamsSummary {
                streaming,
                paused,
                idle,
                total_bytes_per_sec: total_bps,
                connection_limit: GLOBAL_CONFIG.proxy_connection_limit,
            },
        }
    }
}

pub static STREAM_TRACKER: Lazy<StreamTracker> = Lazy::new(StreamTracker::new);

// ============================================================================
// Task Manager (Background & Manual Maintenance Tasks)
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunState {
    pub instance_id: String,
    #[serde(rename = "self")]
    pub is_self: bool,
    pub last_run_at: Option<i64>,
    pub last_duration_ms: Option<u64>,
    pub last_status: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskInfo {
    pub id: String,
    pub label: String,
    pub description: String,
    pub category: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval_ms: Option<u64>,
    pub enabled: bool,
    pub destructive: bool,
    pub multi_replica: String,
    pub running: bool,
    pub last_run_at: Option<i64>,
    pub last_duration_ms: Option<u64>,
    pub last_status: Option<String>,
    pub last_error: Option<String>,
    pub next_run_at: Option<i64>,
    pub runs: Vec<TaskRunState>,
    pub claimed_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRunResult {
    pub ok: bool,
    pub duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

pub struct TaskManagerState {
    pub instance_id: String,
    tasks: Mutex<HashMap<String, TaskInfo>>,
}

impl TaskManagerState {
    fn new() -> Self {
        let instance_id = STREAM_TRACKER.instance_id.clone();
        let defs = vec![
            (
                "clear-expired-cache",
                "Clear Expired Cache",
                "Deletes expired entries from SQLite cache_entries and evicts expired in-memory items.",
                "cache",
                "scheduled",
                Some(3_600_000u64),
                false,
            ),
            (
                "clear-all-cache",
                "Clear All Cache",
                "Drops every cached manifest, stream, catalog, meta, subtitle, and HTTP response entry.",
                "cache",
                "manual",
                None,
                true,
            ),
            (
                "prune-analytics",
                "Prune Old Analytics",
                "Removes raw request, addon, and stream history rows older than 30 days.",
                "maintenance",
                "scheduled",
                Some(86_400_000u64),
                false,
            ),
            (
                "vacuum-sqlite",
                "Optimize SQLite Database",
                "Runs PRAGMA optimize and WAL checkpoint on the embedded SQLite database.",
                "maintenance",
                "manual",
                None,
                false,
            ),
            (
                "refresh-blocklists",
                "Refresh Remote Blocklists",
                "Fetches enabled remote blocklist sources and updates stored release verdicts.",
                "blocklist",
                "scheduled",
                Some(21_600_000u64),
                false,
            ),
            (
                "prune-stale-sessions",
                "Prune Expired Config Sessions",
                "Deletes expired /user/session tokens from SQLite.",
                "maintenance",
                "scheduled",
                Some(3_600_000u64),
                false,
            ),
        ];

        let mut map = HashMap::new();
        for (id, label, desc, cat, kind, interval_ms, destructive) in defs {
            map.insert(
                id.to_string(),
                TaskInfo {
                    id: id.to_string(),
                    label: label.to_string(),
                    description: desc.to_string(),
                    category: cat.to_string(),
                    kind: kind.to_string(),
                    interval_ms,
                    enabled: true,
                    destructive,
                    multi_replica: "all".to_string(),
                    running: false,
                    last_run_at: None,
                    last_duration_ms: None,
                    last_status: None,
                    last_error: None,
                    next_run_at: interval_ms.map(|iv| Utc::now().timestamp_millis() + iv as i64),
                    runs: vec![],
                    claimed_by: None,
                },
            );
        }
        Self {
            instance_id,
            tasks: Mutex::new(map),
        }
    }

    pub fn list(&self) -> Vec<TaskInfo> {
        let guard = self.tasks.lock().expect("task manager lock");
        let mut items: Vec<TaskInfo> = guard.values().cloned().collect();
        items.sort_by(|a, b| a.category.cmp(&b.category).then_with(|| a.id.cmp(&b.id)));
        items
    }

    pub fn get(&self, id: &str) -> Option<TaskInfo> {
        let guard = self.tasks.lock().expect("task manager lock");
        guard.get(id).cloned()
    }

    pub fn try_start(&self, id: &str) -> Result<bool, String> {
        let mut guard = self.tasks.lock().expect("task manager lock");
        let Some(t) = guard.get_mut(id) else {
            return Ok(false);
        };
        if t.running {
            return Err("Task already running".to_string());
        }
        t.running = true;
        t.claimed_by = Some(self.instance_id.clone());
        Ok(true)
    }

    pub fn finish(&self, id: &str, ok: bool, duration_ms: u64, error: Option<String>) {
        let mut guard = self.tasks.lock().expect("task manager lock");
        if let Some(t) = guard.get_mut(id) {
            let now = Utc::now().timestamp_millis();
            t.running = false;
            t.claimed_by = None;
            t.last_run_at = Some(now);
            t.last_duration_ms = Some(duration_ms);
            t.last_status = Some(if ok { "ok".to_string() } else { "error".to_string() });
            t.last_error = error.clone();
            if let Some(iv) = t.interval_ms {
                t.next_run_at = Some(now + iv as i64);
            }
            t.runs.insert(
                0,
                TaskRunState {
                    instance_id: self.instance_id.clone(),
                    is_self: true,
                    last_run_at: Some(now),
                    last_duration_ms: Some(duration_ms),
                    last_status: t.last_status.clone(),
                    last_error: error,
                },
            );
            if t.runs.len() > 10 {
                t.runs.truncate(10);
            }
        }
    }
}

pub static TASK_MANAGER: Lazy<TaskManagerState> = Lazy::new(TaskManagerState::new);

pub fn format_timestamp_iso(ts_ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ts_ms)
        .unwrap_or_else(Utc::now)
        .to_rfc3339()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_ring_buffer_filters_and_queries() {
        let buf = LogRingBuffer::new();
        buf.push_event("info", Some("server"), "Server booted", None);
        buf.push_event("warn", Some("auth"), "Failed login attempt", None);
        buf.push_event("error", Some("debrid"), "Upstream timeout 504", None);

        let warn_only = buf.query(&LogQuery {
            levels: Some(vec!["warn".into(), "error".into()]),
            ..Default::default()
        });
        assert_eq!(warn_only.logs.len(), 2);

        let regex_match = buf.query(&LogQuery {
            q: Some("timeout\\s+\\d+".into()),
            regex: true,
            ..Default::default()
        });
        assert_eq!(regex_match.logs.len(), 1);
        assert!(regex_match.logs[0].line.contains("Upstream timeout 504"));
    }

    #[test]
    fn system_metrics_reads_proc_and_history() {
        let collector = SystemMetricsCollector::new();
        collector.record_sample();
        let snap = collector.snapshot();
        assert!(snap.cpu.cores >= 1);
        assert!(snap.process.pid > 0);
        assert!(!collector.history().is_empty());
    }
}
