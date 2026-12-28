use chrono::Utc;
use dashmap::DashMap;
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::process::Command;
use tokio::sync::{broadcast, Notify};
use uuid::Uuid;

use crate::db::Database;
use crate::error::{ApiError, ErrorCode};

pub const MEDIA_INFO_PROBE_PATHS: &[&str] = &["stremio", "jellyfin", "library", "shares"];
pub const PROBE_OUTCOMES: &[&str] = &[
    "stored",
    "sent",
    "applied",
    "empty",
    "failed",
    "timeout",
    "cancelled",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeJob {
    pub id: String,
    pub release_key: String,
    pub file: String,
    pub path: String,
    pub kind: String,
    pub reader: String,
    pub stage: String,
    pub queued_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    pub bytes_read: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProberSnapshot {
    pub enabled: bool,
    pub jobs: Vec<ProbeJob>,
    pub limits: ProbeLimits,
    pub ffprobe: FfprobeStatus,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeLimits {
    pub concurrency: usize,
    pub queue: usize,
    pub timeout_seconds: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FfprobeStatus {
    pub path: String,
    pub missing: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeRequest {
    pub url: String,
    pub release_key: Option<String>,
    pub file: Option<String>,
    pub path: Option<String>,
    pub kind: Option<String>,
    pub reader: Option<String>,
    pub origin: Option<String>,
    pub title: Option<String>,
    pub size: Option<i64>,
}

struct LiveJobEntry {
    job: ProbeJob,
    cancelled: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
}

pub struct MediaInfoProber {
    jobs: DashMap<String, LiveJobEntry>,
    events: broadcast::Sender<Option<String>>,
    ffprobe_missing: AtomicBool,
    total_probes: AtomicU64,
}

pub static MEDIA_INFO_PROBER: Lazy<MediaInfoProber> = Lazy::new(|| {
    let (tx, _rx) = broadcast::channel(64);
    MediaInfoProber {
        jobs: DashMap::new(),
        events: tx,
        ffprobe_missing: AtomicBool::new(false),
        total_probes: AtomicU64::new(0),
    }
});

pub fn configured_ffprobe_path() -> String {
    std::env::var("FFPROBE_PATH")
        .ok()
        .map(|s| s.trim().trim_matches('"').trim_matches('\'').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "ffprobe".to_string())
}

pub fn configured_probe_enabled() -> bool {
    match std::env::var("MEDIA_INFO_PROBE") {
        Ok(v) => !matches!(v.trim().to_ascii_lowercase().as_str(), "false" | "0" | "no"),
        Err(_) => true,
    }
}

pub fn configured_probe_timeout_secs() -> u64 {
    std::env::var("MEDIA_INFO_PROBE_TIMEOUT")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(90)
}

pub async fn ffprobe_version(path: &str) -> Option<String> {
    let fut = Command::new(path).arg("-version").output();
    let out = match tokio::time::timeout(Duration::from_secs(3), fut).await {
        Ok(Ok(o)) if o.status.success() => o,
        _ => {
            MEDIA_INFO_PROBER.ffprobe_missing.store(true, Ordering::Relaxed);
            return None;
        }
    };
    MEDIA_INFO_PROBER.ffprobe_missing.store(false, Ordering::Relaxed);
    let text = String::from_utf8_lossy(&out.stdout);
    text.lines()
        .next()
        .map(|l| l.trim().to_string())
        .filter(|s| !s.is_empty())
}

impl MediaInfoProber {
    pub fn subscribe(&self) -> broadcast::Receiver<Option<String>> {
        self.events.subscribe()
    }

    pub fn snapshot(&self, ffprobe_path: &str, enabled: bool) -> ProberSnapshot {
        let mut jobs: Vec<ProbeJob> = self.jobs.iter().map(|e| e.value().job.clone()).collect();
        jobs.sort_unstable_by_key(|j| j.queued_at);
        ProberSnapshot {
            enabled,
            jobs,
            limits: ProbeLimits {
                concurrency: 1,
                queue: 50,
                timeout_seconds: configured_probe_timeout_secs(),
            },
            ffprobe: FfprobeStatus {
                path: ffprobe_path.to_string(),
                missing: self.ffprobe_missing.load(Ordering::Relaxed),
            },
        }
    }

    pub fn cancel(&self, id: &str) -> bool {
        let Some(entry) = self.jobs.get(id) else {
            return false;
        };
        entry.cancelled.store(true, Ordering::SeqCst);
        entry.cancel_notify.notify_waiters();
        true
    }

    pub async fn probe_url(&self, db: &Database, req: ProbeRequest) -> Result<Value, ApiError> {
        let ffprobe_path = configured_ffprobe_path();
        let timeout_secs = configured_probe_timeout_secs();
        let url = req.url.trim().to_string();
        if url.is_empty() {
            return Err(ApiError::with_message(
                ErrorCode::BadRequest,
                "url is required for media-info probe",
            ));
        }

        let job_id = Uuid::new_v4().to_string();
        let now_ms = Utc::now().timestamp_millis();
        let release_key = req
            .release_key
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("url:{job_id}"));
        let file = req
            .file
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                url.rsplit('/')
                    .next()
                    .and_then(|s| s.split('?').next())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("stream.mkv")
                    .to_string()
            });
        let path = req
            .path
            .filter(|p| MEDIA_INFO_PROBE_PATHS.contains(&p.as_str()))
            .unwrap_or_else(|| "library".to_string());
        let kind = req
            .kind
            .filter(|k| matches!(k.as_str(), "usenet" | "torrent"))
            .unwrap_or_else(|| "torrent".to_string());
        let reader = req
            .reader
            .filter(|r| matches!(r.as_str(), "engine" | "http" | "api"))
            .unwrap_or_else(|| "http".to_string());
        let origin = req
            .origin
            .filter(|o| !o.trim().is_empty())
            .unwrap_or_else(|| "local".to_string());

        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_notify = Arc::new(Notify::new());
        let job = ProbeJob {
            id: job_id.clone(),
            release_key: release_key.clone(),
            file: file.clone(),
            path: path.clone(),
            kind: kind.clone(),
            reader: reader.clone(),
            stage: "probing".to_string(),
            queued_at: now_ms,
            started_at: Some(now_ms),
            bytes_read: 0,
        };
        self.jobs.insert(
            job_id.clone(),
            LiveJobEntry {
                job: job.clone(),
                cancelled: cancelled.clone(),
                cancel_notify: cancel_notify.clone(),
            },
        );
        self.total_probes.fetch_add(1, Ordering::Relaxed);
        let _ = self.events.send(None);

        let started = Instant::now();
        let mut cmd = Command::new(&ffprobe_path);
        cmd.args([
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
            &url,
        ]);
        cmd.kill_on_drop(true);

        let mut outcome = "failed".to_string();
        let mut err_msg: Option<String> = None;
        let mut info_json: Option<Value> = None;
        let mut tracks_count: Option<i64> = None;

        tokio::select! {
            _ = cancel_notify.notified() => {
                outcome = "cancelled".to_string();
                err_msg = Some("Cancelled from dashboard".to_string());
            }
            _ = tokio::time::sleep(Duration::from_secs(timeout_secs)) => {
                outcome = "timeout".to_string();
                err_msg = Some(format!("ffprobe exceeded {timeout_secs}s timeout"));
            }
            res = cmd.output() => {
                match res {
                    Ok(output) if output.status.success() => {
                        self.ffprobe_missing.store(false, Ordering::Relaxed);
                        match serde_json::from_slice::<Value>(&output.stdout) {
                            Ok(parsed) => {
                                let tracks = parsed
                                    .get("streams")
                                    .and_then(|s| s.as_array())
                                    .map(|a| a.len() as i64)
                                    .unwrap_or(0);
                                tracks_count = Some(tracks);
                                if tracks == 0 {
                                    outcome = "empty".to_string();
                                } else {
                                    outcome = "stored".to_string();
                                    info_json = Some(parsed);
                                }
                            }
                            Err(e) => {
                                outcome = "failed".to_string();
                                err_msg = Some(format!("Invalid ffprobe JSON: {e}"));
                            }
                        }
                    }
                    Ok(output) => {
                        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
                        outcome = if cancelled.load(Ordering::SeqCst) {
                            "cancelled".to_string()
                        } else {
                            "failed".to_string()
                        };
                        err_msg = Some(if stderr.is_empty() {
                            format!("ffprobe exited with status {}", output.status)
                        } else {
                            stderr
                        });
                    }
                    Err(e) => {
                        if e.kind() == std::io::ErrorKind::NotFound {
                            self.ffprobe_missing.store(true, Ordering::Relaxed);
                        }
                        outcome = "failed".to_string();
                        err_msg = Some(format!("Failed to launch ffprobe ({ffprobe_path}): {e}"));
                    }
                }
            }
        }

        let finished_ms = Utc::now().timestamp_millis();
        let read_ms = started.elapsed().as_millis() as i64;
        self.jobs.remove(&job_id);
        let _ = self.events.send(Some(outcome.clone()));

        db.media_info_record_probe(
            &job_id,
            &release_key,
            &file,
            &path,
            &kind,
            &reader,
            &outcome,
            err_msg.as_deref(),
            now_ms,
            Some(now_ms),
            finished_ms,
            read_ms,
            0,
            tracks_count,
            info_json.as_ref(),
            &origin,
            req.size,
            req.title.as_deref(),
        )
        .await?;

        Ok(json!({
            "id": job_id,
            "releaseKey": release_key,
            "file": file,
            "path": path,
            "kind": kind,
            "reader": reader,
            "outcome": outcome,
            "error": err_msg,
            "readMs": read_ms,
            "tracks": tracks_count,
            "info": info_json,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_has_expected_fields() {
        let snap = MEDIA_INFO_PROBER.snapshot("ffprobe", true);
        let v = serde_json::to_value(snap).expect("serialize snapshot");
        assert_eq!(v["enabled"], true);
        assert_eq!(v["ffprobe"]["path"], "ffprobe");
        assert!(v["jobs"].is_array());
        assert!(!MEDIA_INFO_PROBER.cancel("nonexistent-job"));
    }
}
