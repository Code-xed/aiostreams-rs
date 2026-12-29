use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chrono::Utc;
use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use once_cell::sync::Lazy;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use uuid::Uuid;

use aiostreams_core::auth::verify_session;
use aiostreams_core::config::GLOBAL_CONFIG;
use aiostreams_core::sync_group::{
    GroupEvent, GroupRequest, GroupStateType, QueueItemInput, SyncGroup,
};

use crate::state::{ApiResponse, AppState};

const PARTY_PROTOCOL: u64 = 1;
const MAX_MEMBERS: usize = 16;
const MAX_CHAT_HISTORY: usize = 20;
const LIFETIME_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartyLock {
    pub control: bool,
    pub joins: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartyChat {
    pub from: String,
    pub text: String,
    pub at: i64,
}

#[derive(Debug, Clone)]
struct Seat {
    id: String,
    key: String,
    name: String,
    avatar: Option<String>,
    host_addr: String,
    connected: bool,
    offset_ms: Option<i64>,
    conn_id: Option<String>,
}

#[derive(Debug, Clone)]
struct HomeInfo {
    code: String,
    host_name: String,
    avatar: Option<String>,
    since: i64,
}

struct PartyRoom {
    id: String,
    group: SyncGroup,
    expires_at: i64,
    host_seat: String,
    lock: PartyLock,
    home: Option<HomeInfo>,
    seats: HashMap<String, Seat>,
    banned_addrs: Vec<String>,
    chat: VecDeque<PartyChat>,
    connections: HashMap<String, mpsc::UnboundedSender<String>>,
}

static PARTIES: Lazy<DashMap<String, Arc<Mutex<PartyRoom>>>> = Lazy::new(DashMap::new);

pub fn relay_mode() -> &'static str {
    let raw = std::env::var("PARTY_RELAY")
        .unwrap_or_else(|_| "off".to_string())
        .trim()
        .trim_matches('"')
        .to_ascii_lowercase();
    match raw.as_str() {
        "public" => "public",
        "users" if GLOBAL_CONFIG.auth_required => "users",
        _ => "off",
    }
}

fn max_parties() -> usize {
    std::env::var("PARTY_MAX_PARTIES")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(1000)
}

fn ticket_key() -> Vec<u8> {
    let mut h = Sha256::new();
    h.update(b"party-ticket:");
    h.update(GLOBAL_CONFIG.secret_key);
    h.finalize().to_vec()
}

fn sign_ticket(role: &str, party_id: &str, expires_at: i64) -> String {
    let exp_b36 = radix36(expires_at.max(0) as u64);
    let mut mac = <Hmac<Sha256>>::new_from_slice(&ticket_key()).expect("hmac key");
    mac.update(format!("{role}.{party_id}.{exp_b36}").as_bytes());
    let sig = mac.finalize().into_bytes();
    format!("{exp_b36}.{}", URL_SAFE_NO_PAD.encode(&sig[..16]))
}

fn verify_ticket(role: &str, party_id: &str, ticket: &str) -> Option<i64> {
    let (exp_b36, sig_b64) = ticket.split_once('.')?;
    let given = URL_SAFE_NO_PAD.decode(sig_b64).ok()?;
    let mut mac = <Hmac<Sha256>>::new_from_slice(&ticket_key()).ok()?;
    mac.update(format!("{role}.{party_id}.{exp_b36}").as_bytes());
    let wanted = mac.finalize().into_bytes();
    if given.len() != 16 || given.as_slice() != &wanted[..16] {
        return None;
    }
    let exp = u64::from_str_radix(exp_b36, 36).ok()? as i64;
    (exp > Utc::now().timestamp_millis()).then_some(exp)
}

fn radix36(mut n: u64) -> String {
    if n == 0 {
        return "0".to_string();
    }
    const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut out = Vec::new();
    while n > 0 {
        out.push(DIGITS[(n % 36) as usize]);
        n /= 36;
    }
    out.reverse();
    String::from_utf8(out).unwrap_or_else(|_| "0".to_string())
}

fn random_key() -> String {
    let bytes = Uuid::new_v4().into_bytes();
    URL_SAFE_NO_PAD.encode(bytes)
}

fn random_member_id() -> String {
    let raw = Uuid::new_v4().simple().to_string();
    raw[..12].to_string()
}

fn hash_address(addr: &str) -> String {
    let mut h = Sha256::new();
    h.update(b"party-address:");
    h.update(GLOBAL_CONFIG.secret_key);
    h.update(addr.as_bytes());
    let digest = h.finalize();
    URL_SAFE_NO_PAD.encode(&digest[..16])
}

fn extract_bearer_or_session(headers: &HeaderMap) -> Option<String> {
    if let Some(auth) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(tok) = auth.strip_prefix("Bearer ").or_else(|| auth.strip_prefix("bearer ")) {
            return Some(tok.trim().to_string());
        }
    }
    if let Some(tok) = headers
        .get("x-emby-token")
        .or_else(|| headers.get("x-mediabrowser-token"))
        .and_then(|v| v.to_str().ok())
    {
        if !tok.trim().is_empty() {
            return Some(tok.trim().to_string());
        }
    }
    if let Some(cookie) = headers
        .get(axum::http::header::COOKIE)
        .and_then(|v| v.to_str().ok())
    {
        for part in cookie.split(';') {
            let trimmed = part.trim();
            if let Some(val) = trimmed.strip_prefix("aiostreams.session=") {
                return Some(val.to_string());
            }
        }
    }
    None
}

fn is_valid_server_user(token: Option<&str>) -> Option<String> {
    let tok = token?;
    if let Some(sess) = verify_session(Some(tok)) {
        return Some(sess.username);
    }
    if GLOBAL_CONFIG.auth_users.contains_key(tok) {
        return Some(tok.to_string());
    }
    None
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/status", get(party_status))
        .route("/v1", get(party_v1_entry))
        .route("/v1/", get(party_v1_entry))
        .route("/v1/parties", get(list_parties))
}

async fn party_status() -> impl IntoResponse {
    ApiResponse::ok(json!({
        "enabled": true,
        "relay": relay_mode(),
        "rooms": PARTIES.len(),
    }))
}

async fn list_parties(State(_state): State<AppState>, headers: HeaderMap) -> Response {
    let tok = extract_bearer_or_session(&headers);
    if is_valid_server_user(tok.as_deref()).is_none() {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "Sign in to this server first" })),
        )
            .into_response();
    }
    let now = Utc::now().timestamp_millis();
    let mut listed = Vec::new();
    for entry in PARTIES.iter() {
        if let Ok(room) = entry.value().lock() {
            if room.expires_at <= now {
                continue;
            }
            if let Some(ref home) = room.home {
                listed.push(json!({
                    "party": room.id,
                    "code": home.code,
                    "host": home.host_name,
                    "avatar": home.avatar,
                    "members": room.seats.len(),
                    "since": home.since,
                }));
            }
        }
    }
    Json(json!({ "parties": listed })).into_response()
}

async fn party_v1_entry(
    State(state): State<AppState>,
    req: axum::extract::Request,
) -> Response {
    use axum::extract::FromRequestParts;
    let is_upgrade = req
        .headers()
        .get(axum::http::header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false);
    if is_upgrade {
        let client_ip = req
            .headers()
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(',').next())
            .unwrap_or("127.0.0.1")
            .trim()
            .to_string();
        let (mut parts, _) = req.into_parts();
        if let Ok(ws) = WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
            return ws.on_upgrade(move |socket| handle_ws(socket, client_ip));
        }
    }
    Json(json!({
        "v": PARTY_PROTOCOL,
        "relay": relay_mode(),
    }))
    .into_response()
}

impl PartyRoom {
    fn member_infos(&self) -> Vec<Value> {
        self.seats
            .values()
            .map(|s| {
                let buffering = self
                    .group
                    .members
                    .get(&s.id)
                    .is_some_and(|m| m.buffering);
                json!({
                    "id": s.id,
                    "name": s.name,
                    "avatar": s.avatar,
                    "host": s.id == self.host_seat,
                    "away": !s.connected,
                    "buffering": buffering,
                    "offsetMs": if buffering { None } else { s.offset_ms },
                })
            })
            .collect()
    }

    fn broadcast(&self, msg: &Value, except_conn: Option<&str>) {
        let text = msg.to_string();
        for (cid, tx) in &self.connections {
            if except_conn.is_some_and(|ex| ex == cid) {
                continue;
            }
            let _ = tx.send(text.clone());
        }
    }

    fn broadcast_group_events(&self, events: Vec<GroupEvent>, by: Option<&str>) {
        for ev in events {
            match ev {
                GroupEvent::Command(cmd) => {
                    self.broadcast(&json!({ "t": "command", "command": cmd }), None);
                }
                GroupEvent::Queue(queue) => {
                    self.broadcast(
                        &json!({ "t": "queue", "queue": queue, "by": by }),
                        None,
                    );
                }
                GroupEvent::State { state, reason } => {
                    self.broadcast(
                        &json!({ "t": "state", "state": state, "reason": reason, "by": by }),
                        None,
                    );
                }
            }
        }
    }

    fn welcome_payload(&self, seat: &Seat) -> Value {
        json!({
            "t": "welcome",
            "party": self.id,
            "you": seat.id,
            "seat": seat.key,
            "ticket": sign_ticket("party", &self.id, self.expires_at),
            "host": if seat.id == self.host_seat {
                Some(sign_ticket("host", &self.id, self.expires_at))
            } else {
                None
            },
            "state": self.group.state,
            "lock": self.lock,
            "members": self.member_infos(),
            "chat": self.chat,
            "now": Utc::now().timestamp_millis(),
        })
    }

    fn preview_payload(&self) -> Value {
        let playing = if self.group.state == GroupStateType::Idle {
            Value::Null
        } else if let Some(item) = self.group.playing_item() {
            json!({
                "ref": item.item_ref,
                "positionMs": self.group.current_position_ms(),
            })
        } else {
            Value::Null
        };
        let members: Vec<Value> = self
            .seats
            .values()
            .map(|s| {
                json!({
                    "name": s.name,
                    "avatar": s.avatar,
                    "host": s.id == self.host_seat,
                    "away": !s.connected,
                })
            })
            .collect();
        json!({
            "t": "preview",
            "preview": {
                "members": members,
                "state": self.group.state,
                "playing": playing,
                "full": self.seats.len() >= MAX_MEMBERS,
            }
        })
    }
}

#[derive(Debug, Deserialize)]
struct ResumeStatePayload {
    items: Vec<QueueItemInput>,
    index: usize,
    #[serde(rename = "positionMs")]
    position_ms: f64,
    playing: bool,
}

#[derive(Debug, Deserialize)]
struct HostClaimPayload {
    ticket: String,
    lock: PartyLock,
}

async fn handle_ws(socket: WebSocket, client_ip: String) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
    let conn_id = Uuid::new_v4().to_string();
    let addr_hash = hash_address(&client_ip);

    let writer = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if ws_tx.send(Message::Text(msg.into())).await.is_err() {
                break;
            }
        }
    });

    let mut active_party: Option<String> = None;
    let mut active_seat: Option<String> = None;

    while let Some(Ok(frame)) = ws_rx.next().await {
        let text = match frame {
            Message::Text(t) => t.to_string(),
            Message::Close(_) => break,
            Message::Ping(_) | Message::Pong(_) | Message::Binary(_) => continue,
        };
        let Ok(v) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        let msg_type = v.get("t").and_then(|t| t.as_str()).unwrap_or("");

        match msg_type {
            "ping" => {
                let t0 = v.get("t0").cloned().unwrap_or(json!(0));
                let now = Utc::now().timestamp_millis();
                if let (Some(pid), Some(sid)) = (&active_party, &active_seat) {
                    if let Some(rtt) = v.get("rtt").and_then(|r| r.as_u64()) {
                        if let Some(room_arc) = PARTIES.get(pid) {
                            if let Ok(mut room) = room_arc.lock() {
                                room.group.set_member_ping(sid, rtt);
                            }
                        }
                    }
                }
                let _ = out_tx.send(json!({ "t": "pong", "t0": t0, "t1": now, "t2": now }).to_string());
            }
            "peek" => {
                let version = v.get("v").and_then(|n| n.as_u64()).unwrap_or(0);
                if version != PARTY_PROTOCOL {
                    let _ = out_tx.send(json!({ "t": "error", "code": "version" }).to_string());
                    break;
                }
                let pid = v.get("party").and_then(|s| s.as_str()).unwrap_or("");
                if let Some(room_arc) = PARTIES.get(pid) {
                    if let Ok(room) = room_arc.lock() {
                        if room.banned_addrs.contains(&addr_hash) {
                            let _ = out_tx.send(json!({ "t": "error", "code": "denied" }).to_string());
                        } else {
                            let _ = out_tx.send(room.preview_payload().to_string());
                        }
                    }
                } else {
                    let _ = out_tx.send(json!({ "t": "error", "code": "not-found" }).to_string());
                }
                break;
            }
            "create" => {
                if active_party.is_some() {
                    let _ = out_tx.send(json!({ "t": "error", "code": "invalid" }).to_string());
                    continue;
                }
                let version = v.get("v").and_then(|n| n.as_u64()).unwrap_or(0);
                if version != PARTY_PROTOCOL {
                    let _ = out_tx.send(json!({ "t": "error", "code": "version" }).to_string());
                    break;
                }
                let token = v.get("token").and_then(|s| s.as_str());
                let user_name = is_valid_server_user(token);
                if relay_mode() != "public" && user_name.is_none() {
                    let _ = out_tx.send(json!({ "t": "error", "code": "denied" }).to_string());
                    break;
                }
                let pid = v.get("party").and_then(|s| s.as_str()).unwrap_or("").to_string();
                let name = v.get("name").and_then(|s| s.as_str()).unwrap_or("").to_string();
                if pid.is_empty() || name.is_empty() {
                    let _ = out_tx.send(json!({ "t": "error", "code": "invalid" }).to_string());
                    break;
                }
                if PARTIES.contains_key(&pid) {
                    let _ = out_tx.send(json!({ "t": "error", "code": "exists" }).to_string());
                    break;
                }
                if PARTIES.len() >= max_parties() {
                    let _ = out_tx.send(json!({ "t": "error", "code": "busy" }).to_string());
                    break;
                }
                let avatar = v.get("avatar").and_then(|s| s.as_str()).map(str::to_string);
                let code = v.get("code").and_then(|s| s.as_str()).map(str::to_string);
                let seat_id = random_member_id();
                let now = Utc::now().timestamp_millis();
                let seat = Seat {
                    id: seat_id.clone(),
                    key: random_key(),
                    name: name.clone(),
                    avatar: avatar.clone(),
                    host_addr: addr_hash.clone(),
                    connected: true,
                    offset_ms: None,
                    conn_id: Some(conn_id.clone()),
                };
                let mut group = SyncGroup::new();
                group.add_member(seat_id.clone(), name);
                let home = match (user_name, code) {
                    (Some(host_name), Some(c)) => Some(HomeInfo {
                        code: c,
                        host_name,
                        avatar,
                        since: now,
                    }),
                    _ => None,
                };
                let mut seats = HashMap::new();
                seats.insert(seat_id.clone(), seat.clone());
                let mut connections = HashMap::new();
                connections.insert(conn_id.clone(), out_tx.clone());
                let room = PartyRoom {
                    id: pid.clone(),
                    group,
                    expires_at: now + LIFETIME_MS,
                    host_seat: seat_id.clone(),
                    lock: PartyLock {
                        control: false,
                        joins: false,
                    },
                    home,
                    seats,
                    banned_addrs: Vec::new(),
                    chat: VecDeque::with_capacity(MAX_CHAT_HISTORY),
                    connections,
                };
                let welcome = room.welcome_payload(&seat);
                PARTIES.insert(pid.clone(), Arc::new(Mutex::new(room)));
                active_party = Some(pid);
                active_seat = Some(seat_id);
                let _ = out_tx.send(welcome.to_string());
            }
            "join" | "resume" => {
                if active_party.is_some() {
                    let _ = out_tx.send(json!({ "t": "error", "code": "invalid" }).to_string());
                    continue;
                }
                let version = v.get("v").and_then(|n| n.as_u64()).unwrap_or(0);
                if version != PARTY_PROTOCOL {
                    let _ = out_tx.send(json!({ "t": "error", "code": "version" }).to_string());
                    break;
                }
                let pid = v.get("party").and_then(|s| s.as_str()).unwrap_or("").to_string();
                let name = v.get("name").and_then(|s| s.as_str()).unwrap_or("").to_string();
                let avatar = v.get("avatar").and_then(|s| s.as_str()).map(str::to_string);
                if pid.is_empty() || name.is_empty() {
                    let _ = out_tx.send(json!({ "t": "error", "code": "invalid" }).to_string());
                    break;
                }

                if !PARTIES.contains_key(&pid) {
                    if msg_type == "resume" {
                        let ticket = v.get("ticket").and_then(|s| s.as_str()).unwrap_or("");
                        let Some(exp) = verify_ticket("party", &pid, ticket) else {
                            let _ = out_tx.send(json!({ "t": "error", "code": "not-found" }).to_string());
                            break;
                        };
                        let Ok(state_payload) = serde_json::from_value::<ResumeStatePayload>(
                            v.get("state").cloned().unwrap_or(Value::Null),
                        ) else {
                            let _ = out_tx.send(json!({ "t": "error", "code": "invalid" }).to_string());
                            break;
                        };
                        let seat_id = random_member_id();
                        let seat = Seat {
                            id: seat_id.clone(),
                            key: random_key(),
                            name: name.clone(),
                            avatar,
                            host_addr: addr_hash.clone(),
                            connected: true,
                            offset_ms: None,
                            conn_id: Some(conn_id.clone()),
                        };
                        let mut lock = PartyLock {
                            control: false,
                            joins: false,
                        };
                        if let Some(hc_val) = v.get("host") {
                            if let Ok(hc) = serde_json::from_value::<HostClaimPayload>(hc_val.clone()) {
                                if verify_ticket("host", &pid, &hc.ticket).is_some() {
                                    lock = hc.lock;
                                }
                            }
                        }
                        let mut group = SyncGroup::new();
                        group.add_member(seat_id.clone(), name);
                        let _ = group.handle(
                            &seat_id,
                            GroupRequest::Play {
                                items: state_payload.items,
                                index: state_payload.index,
                                start_ms: state_payload.position_ms,
                            },
                        );
                        if !state_payload.playing {
                            let _ = group.handle(&seat_id, GroupRequest::Pause);
                        }
                        let mut seats = HashMap::new();
                        seats.insert(seat_id.clone(), seat.clone());
                        let mut connections = HashMap::new();
                        connections.insert(conn_id.clone(), out_tx.clone());
                        let room = PartyRoom {
                            id: pid.clone(),
                            group,
                            expires_at: exp,
                            host_seat: seat_id.clone(),
                            lock,
                            home: None,
                            seats,
                            banned_addrs: Vec::new(),
                            chat: VecDeque::with_capacity(MAX_CHAT_HISTORY),
                            connections,
                        };
                        let welcome = room.welcome_payload(&seat);
                        PARTIES.insert(pid.clone(), Arc::new(Mutex::new(room)));
                        active_party = Some(pid);
                        active_seat = Some(seat_id);
                        let _ = out_tx.send(welcome.to_string());
                        continue;
                    }
                    let _ = out_tx.send(json!({ "t": "error", "code": "not-found" }).to_string());
                    break;
                }

                let room_arc = PARTIES.get(&pid).map(|e| e.value().clone()).unwrap();
                let mut err_code: Option<&str> = None;
                let mut welcome_msg: Option<Value> = None;
                if let Ok(mut room) = room_arc.lock() {
                    let seat_key = v.get("seat").and_then(|s| s.as_str());
                    let existing_id = seat_key.and_then(|sk| {
                        room.seats
                            .values()
                            .find(|s| s.key == sk)
                            .map(|s| s.id.clone())
                    });
                    if existing_id.is_none() {
                        if room.banned_addrs.contains(&addr_hash) {
                            err_code = Some("denied");
                        } else if room.lock.joins {
                            err_code = Some("locked");
                        } else if room.seats.len() >= MAX_MEMBERS {
                            err_code = Some("full");
                        }
                    }
                    if err_code.is_none() {
                        let seat_id = existing_id.unwrap_or_else(random_member_id);
                        let seat_entry = room.seats.entry(seat_id.clone()).or_insert_with(|| Seat {
                            id: seat_id.clone(),
                            key: random_key(),
                            name: name.clone(),
                            avatar: avatar.clone(),
                            host_addr: addr_hash.clone(),
                            connected: true,
                            offset_ms: None,
                            conn_id: Some(conn_id.clone()),
                        });
                        seat_entry.name = name.clone();
                        seat_entry.avatar = avatar;
                        seat_entry.connected = true;
                        seat_entry.conn_id = Some(conn_id.clone());
                        let seat_clone = seat_entry.clone();
                        room.group.add_member(seat_id.clone(), name);
                        room.connections.insert(conn_id.clone(), out_tx.clone());
                        welcome_msg = Some(room.welcome_payload(&seat_clone));
                        let members = room.member_infos();
                        room.broadcast(
                            &json!({ "t": "members", "members": members, "joined": seat_id }),
                            Some(&conn_id),
                        );
                        active_party = Some(pid);
                        active_seat = Some(seat_id);
                    }
                }
                if let Some(code) = err_code {
                    let _ = out_tx.send(json!({ "t": "error", "code": code }).to_string());
                    break;
                }
                if let Some(w) = welcome_msg {
                    let _ = out_tx.send(w.to_string());
                }
            }
            "request" => {
                let (Some(pid), Some(sid)) = (&active_party, &active_seat) else {
                    continue;
                };
                let Ok(req) = serde_json::from_value::<GroupRequest>(
                    v.get("request").cloned().unwrap_or(Value::Null),
                ) else {
                    continue;
                };
                if let Some(room_arc) = PARTIES.get(pid) {
                    if let Ok(mut room) = room_arc.lock() {
                        if room.lock.control && room.host_seat != *sid && !req.is_uncontrolled() {
                            let _ = out_tx.send(json!({ "t": "error", "code": "control" }).to_string());
                            continue;
                        }
                        let by = (!req.is_uncontrolled()).then_some(sid.as_str());
                        let events = room.group.handle(sid, req);
                        room.broadcast_group_events(events, by);
                    }
                }
            }
            "chat" => {
                let (Some(pid), Some(sid)) = (&active_party, &active_seat) else {
                    continue;
                };
                let Some(chat_text) = v.get("text").and_then(|s| s.as_str()) else {
                    continue;
                };
                if let Some(room_arc) = PARTIES.get(pid) {
                    if let Ok(mut room) = room_arc.lock() {
                        let msg = PartyChat {
                            from: sid.clone(),
                            text: chat_text.to_string(),
                            at: Utc::now().timestamp_millis(),
                        };
                        if room.chat.len() >= MAX_CHAT_HISTORY {
                            room.chat.pop_front();
                        }
                        room.chat.push_back(msg.clone());
                        room.broadcast(&json!({ "t": "chat", "message": msg }), None);
                    }
                }
            }
            "react" => {
                let (Some(pid), Some(sid)) = (&active_party, &active_seat) else {
                    continue;
                };
                let Some(emoji) = v.get("emoji").and_then(|s| s.as_str()) else {
                    continue;
                };
                if let Some(room_arc) = PARTIES.get(pid) {
                    if let Ok(room) = room_arc.lock() {
                        room.broadcast(
                            &json!({ "t": "react", "from": sid, "emoji": emoji }),
                            Some(&conn_id),
                        );
                    }
                }
            }
            "name" => {
                let (Some(pid), Some(sid)) = (&active_party, &active_seat) else {
                    continue;
                };
                let Some(new_name) = v.get("name").and_then(|s| s.as_str()) else {
                    continue;
                };
                if let Some(room_arc) = PARTIES.get(pid) {
                    if let Ok(mut room) = room_arc.lock() {
                        if let Some(seat) = room.seats.get_mut(sid) {
                            seat.name = new_name.to_string();
                        }
                        let members = room.member_infos();
                        room.broadcast(&json!({ "t": "members", "members": members }), None);
                    }
                }
            }
            "offset" => {
                let (Some(pid), Some(sid)) = (&active_party, &active_seat) else {
                    continue;
                };
                let offset = v
                    .get("offsetMs")
                    .and_then(|n| n.as_f64())
                    .map(|n| n.round() as i64)
                    .filter(|n| n.abs() >= 1000);
                if let Some(room_arc) = PARTIES.get(pid) {
                    if let Ok(mut room) = room_arc.lock() {
                        if let Some(seat) = room.seats.get_mut(sid) {
                            seat.offset_ms = offset;
                        }
                        let status = json!({
                            "t": "status",
                            "members": room.seats.get(sid).map(|s| json!([{
                                "id": s.id,
                                "host": s.id == room.host_seat,
                                "away": !s.connected,
                                "buffering": room.group.members.get(&s.id).is_some_and(|m| m.buffering),
                                "offsetMs": s.offset_ms,
                            }])).unwrap_or_else(|| json!([])),
                        });
                        room.broadcast(&status, None);
                    }
                }
            }
            "lock" => {
                let (Some(pid), Some(sid)) = (&active_party, &active_seat) else {
                    continue;
                };
                if let Some(room_arc) = PARTIES.get(pid) {
                    if let Ok(mut room) = room_arc.lock() {
                        if room.host_seat == *sid {
                            if let Some(c) = v.get("control").and_then(|b| b.as_bool()) {
                                room.lock.control = c;
                            }
                            if let Some(j) = v.get("joins").and_then(|b| b.as_bool()) {
                                room.lock.joins = j;
                            }
                            room.broadcast(&json!({ "t": "lock", "lock": room.lock }), None);
                        }
                    }
                }
            }
            "kick" => {
                let (Some(pid), Some(sid)) = (&active_party, &active_seat) else {
                    continue;
                };
                let Some(target_id) = v.get("member").and_then(|s| s.as_str()) else {
                    continue;
                };
                if let Some(room_arc) = PARTIES.get(pid) {
                    if let Ok(mut room) = room_arc.lock() {
                        if room.host_seat == *sid && target_id != sid {
                            if let Some(removed) = room.seats.remove(target_id) {
                                room.banned_addrs.push(removed.host_addr);
                                if let Some(cid) = removed.conn_id {
                                    if let Some(tx) = room.connections.remove(&cid) {
                                        let _ = tx.send(json!({ "t": "closed", "reason": "removed" }).to_string());
                                    }
                                }
                                room.group.remove_member(target_id);
                                let members = room.member_infos();
                                room.broadcast(
                                    &json!({ "t": "members", "members": members, "left": target_id }),
                                    None,
                                );
                            }
                        }
                    }
                }
            }
            "leave" => {
                let _ = out_tx.send(json!({ "t": "closed", "reason": "left" }).to_string());
                if let (Some(pid), Some(sid)) = (active_party.take(), active_seat.take()) {
                    remove_member_from_party(&pid, &sid, &conn_id);
                }
                break;
            }
            _ => {}
        }
    }

    if let (Some(pid), Some(sid)) = (active_party, active_seat) {
        if let Some(room_arc) = PARTIES.get(&pid).map(|e| e.value().clone()) {
            let empty = if let Ok(mut room) = room_arc.lock() {
                room.connections.remove(&conn_id);
                if let Some(seat) = room.seats.get_mut(&sid) {
                    if seat.conn_id.as_deref() == Some(&conn_id) {
                        seat.connected = false;
                        seat.conn_id = None;
                    }
                }
                let evs = room.group.handle(&sid, GroupRequest::IgnoreWait { ignore_wait: true });
                room.broadcast_group_events(evs, None);
                let members = room.member_infos();
                room.broadcast(&json!({ "t": "members", "members": members }), None);
                room.connections.is_empty() && room.seats.values().all(|s| !s.connected)
            } else {
                false
            };
            if empty {
                PARTIES.remove(&pid);
            }
        }
    }
    writer.abort();
}

fn remove_member_from_party(pid: &str, sid: &str, conn_id: &str) {
    let Some(room_arc) = PARTIES.get(pid).map(|e| e.value().clone()) else {
        return;
    };
    let should_drop = if let Ok(mut room) = room_arc.lock() {
        room.connections.remove(conn_id);
        room.seats.remove(sid);
        room.group.remove_member(sid);
        if room.seats.is_empty() {
            true
        } else {
            if room.host_seat == sid {
                if let Some(next_id) = room
                    .seats
                    .values()
                    .find(|s| s.connected)
                    .or_else(|| room.seats.values().next())
                    .map(|s| s.id.clone())
                {
                    room.host_seat = next_id.clone();
                    if let Some(cid) = room.seats.get(&next_id).and_then(|s| s.conn_id.as_ref()) {
                        if let Some(tx) = room.connections.get(cid) {
                            let ticket = sign_ticket("host", &room.id, room.expires_at);
                            let _ = tx.send(json!({ "t": "host", "ticket": ticket }).to_string());
                        }
                    }
                }
            }
            let members = room.member_infos();
            room.broadcast(
                &json!({ "t": "members", "members": members, "left": sid }),
                None,
            );
            false
        }
    } else {
        false
    };
    if should_drop {
        PARTIES.remove(pid);
    }
}
